package controller

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	kividbv1alpha1 "github.com/kividbio/kividb-operator/api/v1alpha1"
	"github.com/kividbio/kividb-operator/internal/agentapi"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
)

const defaultUnhealthyThreshold = 30 * time.Second

// podView is the controller's per-pod working state for a single reconcile
// pass, merging the live Pod object with its agent-reported status.
type podView struct {
	pod    *corev1.Pod
	ready  bool
	status *agentapi.StatusResponse // nil if unreachable/not-yet-queried
}

func isPodReady(pod *corev1.Pod) bool {
	if pod.Status.PodIP == "" {
		return false
	}
	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.PodReady {
			return cond.Status == corev1.ConditionTrue
		}
	}
	return false
}

func readyFalseSince(pod *corev1.Pod) (time.Time, bool) {
	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.PodReady && cond.Status != corev1.ConditionTrue {
			return cond.LastTransitionTime.Time, true
		}
	}
	return time.Time{}, false
}

// reconcileRoles is the heart of automatic failover. It:
//  1. Queries every ready pod's agent for its current replication role/offset.
//  2. Confirms (or elects, on first bootstrap) the master.
//  3. Detects a dead/unready master past the configured threshold and
//     promotes the most caught-up replica in its place.
//  4. Ensures every non-master ready pod is REPLICAOF'd to the current
//     master and labeled accordingly.
//
// It returns the per-pod status list, the current master pod name, and
// whether a failover was performed on this pass (used by the caller to
// stamp status.LastFailoverTime).
//
// read is the status as stored at c's resourceVersion, which updateStatus
// tells a newer pass's write by (writeStatus). The fence is written before
// the promotion (recordFence), and goes into read too: it is this pass's
// own write, not a newer pass's.
func (r *KividbClusterReconciler) reconcileRoles(ctx context.Context, c *kividbv1alpha1.KividbCluster, read *kividbv1alpha1.KividbClusterStatus, pods []corev1.Pod) ([]kividbv1alpha1.KividbPodStatus, string, bool, error) {
	log := logf.FromContext(ctx)
	port := getPort(c)

	// held: this pass held a failover back for a replica that did not say
	// what it holds (failoverHeld). Any other pass forgets when that began.
	held := false
	defer func() {
		if !held {
			r.failoverHolds.Delete(c.Namespace + "/" + c.Name)
		}
	}()

	sort.Slice(pods, func(i, j int) bool { return pods[i].Name < pods[j].Name })

	views := make(map[string]*podView, len(pods))
	for i := range pods {
		p := &pods[i]
		v := &podView{pod: p, ready: isPodReady(p)}
		if v.ready {
			if st, err := r.agentFor(c).Status(ctx, p.Status.PodIP); err != nil {
				log.V(1).Info("agent status query failed", "pod", p.Name, "error", err.Error())
			} else {
				v.status = st
			}
		}
		views[p.Name] = v
	}

	currentMasterName := resolveCurrentMaster(pods, views, c.Status.MasterPod)

	previouslySynced := make(map[string]bool, len(c.Status.Pods))
	previous := make(map[string]kividbv1alpha1.KividbPodStatus, len(c.Status.Pods))
	var masterKeysLastSeen int64
	for _, ps := range c.Status.Pods {
		previouslySynced[ps.Name] = ps.Synced
		previous[ps.Name] = ps
		if ps.Name == currentMasterName {
			masterKeysLastSeen = ps.Keys
		}
	}

	threshold := defaultUnhealthyThreshold
	if c.Spec.Failover.UnhealthyThresholdSeconds != nil {
		threshold = time.Duration(*c.Spec.Failover.UnhealthyThresholdSeconds) * time.Second
	}
	failoverEnabled := boolOr(c.Spec.Failover.Enabled, true)

	needsElection := currentMasterName == ""
	needsFailover := false
	failoverHappened := false
	newMasterName := currentMasterName

	if currentMasterName != "" {
		mv, exists := views[currentMasterName]
		switch {
		case !exists:
			needsFailover = failoverEnabled // labeled master pod is gone entirely
		case mv.ready && mv.status != nil && mv.status.Role == agentapi.RoleReplica:
			// The pod the operator considers master is healthy but kividb
			// itself says it is a replica: something demoted it behind the
			// operator's back (a manual REPLICAOF, the GUI's promote
			// action). Left alone this is a silent outage -- the master
			// Service keeps selecting a read-only pod, or worse, the loop
			// below REPLICAOFs the real master at it and builds a
			// replication cycle with no master at all.
			if actual := actualMasterOf(views, currentMasterName); actual != "" {
				// It is cleanly replicating from another pod of this
				// cluster that really is a master: that pod has the data,
				// so follow the topology instead of fighting it.
				log.Info("adopting pod as master: labeled master is replicating from it", "pod", actual, "previousMaster", currentMasterName)
				r.event(c, corev1.EventTypeNormal, "MasterAdopted",
					"%s is now a replica of %s; treating %s as the master", currentMasterName, actual, actual)
				newMasterName = actual
			} else {
				log.Info("re-promoting master: it reports role replica but no other pod is its master", "pod", currentMasterName)
				r.event(c, corev1.EventTypeWarning, "MasterRepromoted",
					"%s was labeled master but reported role replica with no valid master; promoted it again", currentMasterName)
				if err := r.agentFor(c).Promote(ctx, mv.pod.Status.PodIP); err != nil {
					return nil, currentMasterName, false, fmt.Errorf("re-promoting %s: %w", currentMasterName, err)
				}
				// No stream ID: what the pod reports now is no baseline
				// for regressedMaster, the next pass's reading is.
				mv.status = &agentapi.StatusResponse{Role: agentapi.RoleMaster, ReplicationOffset: mv.status.ReplicationOffset, RunID: mv.status.RunID}
			}
		case !mv.ready || mv.status == nil || mv.status.Role != agentapi.RoleMaster:
			if since, unready := readyFalseSince(mv.pod); unready {
				needsFailover = failoverEnabled && time.Since(since) >= threshold
			} else if !mv.ready {
				needsFailover = failoverEnabled
			}
		}
	}

	// A master whose pod is gone, or is another pod than the one recorded
	// (deleted, force-deleted most likely, and made again by the
	// StatefulSet), and whose engine no longer answers, may be coming back
	// on its volume with writes no replica has (#78). Until its new pod is
	// Ready and has reported -- the check below then compares it with its
	// replicas, as a master that restarted in place -- it is waited for, and
	// failed away from once failover.restartWaitSeconds have passed since
	// it was found gone, whether its pod came back or not. A master that
	// restarts in place keeps the unhealthy threshold above.
	// cameBack: the master is back from a wait for it, on this pass.
	var cameBack *restartWaiting
	if mv, exists := views[currentMasterName]; currentMasterName != "" && failoverEnabled && (!exists || podReplaced(previous[currentMasterName], mv.pod)) {
		switch {
		case exists && mv.ready && mv.status != nil:
			cameBack = r.restartWaitOver(c, waitCameBack, currentMasterName)
		default:
			if err := r.waitForUnsynced(ctx, c, currentMasterName, mv, previous[currentMasterName], failoverPool(c, views, masterKeysLastSeen), previouslySynced); err != nil {
				return nil, currentMasterName, false, err
			}
			if err := r.waitForRestart(ctx, c, currentMasterName, mv, previous[currentMasterName]); err != nil {
				return nil, currentMasterName, false, err
			}
			needsFailover = true
		}
	} else if !failoverEnabled {
		r.restartWaitOver(c, waitFailoverOff, currentMasterName)
	} else if mv, exists := views[currentMasterName]; needsFailover && exists {
		// The same pod, unready past unhealthyThresholdSeconds: an engine
		// restarting in place (killed for its memory, say) reloads what it
		// acknowledged from its volume. With no replica in sync, it is
		// waited for as a master whose pod is gone is (#75).
		if err := r.waitForUnsynced(ctx, c, currentMasterName, nil, previous[currentMasterName], failoverPool(c, views, masterKeysLastSeen), previouslySynced); err != nil {
			return nil, currentMasterName, false, err
		}
	} else {
		end := waitMasterChanged
		if exists && mv.ready && mv.status != nil {
			end = waitCameBack // from a wait for it in place, if there was one
		}
		cameBack = r.restartWaitOver(c, end, currentMasterName)
	}
	cameBackUnsynced := cameBack != nil && cameBack.unsynced && cameBack.master == currentMasterName
	if cameBackUnsynced && c.Annotations[kividbv1alpha1.AllowUnsyncedFailoverAnnotation] == "true" {
		// Set for a failover that did not happen: left set, it would end
		// some later wait unasked.
		r.clearFailoverOverrides(ctx, c, read, kividbv1alpha1.AllowUnsyncedFailoverAnnotation)
	}

	// A master that restarted and came back with less than its replicas
	// hold -- from a snapshot older than its last writes -- must not have
	// them resync from it: that discards, on every copy, the writes it had
	// acknowledged since that snapshot. The replica that holds the most
	// takes over instead, and the restarted pod becomes its replica.
	behindOf := ""
	if !needsElection && !needsFailover && failoverEnabled {
		if mv, ok := views[currentMasterName]; ok && mv.ready && mv.status != nil && mv.status.Role == agentapi.RoleMaster {
			if ahead, aheadOffset := regressedMaster(previous[currentMasterName], mv.pod, mv.status, views, previouslySynced, port); ahead != "" {
				log.Info("the master restarted behind its replicas; failing over to the replica that holds the most", "pod", currentMasterName,
					"masterOffset", mv.status.ReplicationOffset, "lastSeenOffset", previous[currentMasterName].ReplicationOffset, "replica", ahead, "replicaOffset", aheadOffset)
				r.event(c, corev1.EventTypeWarning, "MasterRestartedBehind",
					"%s restarted and came back as the master at replication offset %d, behind the %d it had reached and behind %s (offset %d), which holds writes it lost; failing over rather than resyncing the replicas from its older data",
					currentMasterName, mv.status.ReplicationOffset, previous[currentMasterName].ReplicationOffset, ahead, aheadOffset)
				needsFailover = true
				behindOf = ahead
			}
		}
	}

	if needsElection || needsFailover {
		// A replica can be Ready, connected and "in sync" by every other
		// measure and still hold nothing: kividb drops a replica's dataset
		// when a full resync fails part-way, which is what happens to
		// every replica at once when the master is crash-looping (it dies
		// again mid-transfer). Promoting one of those turns a master
		// outage into total data loss -- the old master still has the
		// data on disk, and would be made to resync from the empty one
		// the moment it came back. So when the master was last seen
		// holding data, only replicas that still hold some are eligible,
		// and if none does the failover waits for the master.
		eligible := views
		if needsFailover && masterKeysLastSeen > 0 && c.Annotations[kividbv1alpha1.AllowEmptyFailoverAnnotation] != "true" {
			eligible = withoutEmptied(views)
			if electReplica(eligible, currentMasterName) == "" && electReplica(views, currentMasterName) != "" {
				r.event(c, corev1.EventTypeWarning, "FailoverBlocked",
					"master %s is unavailable, but no ready replica holds any data (the master last reported %d keys); waiting for it to return rather than promoting an empty replica. Set the %s annotation to \"true\" to fail over anyway.",
					currentMasterName, masterKeysLastSeen, kividbv1alpha1.AllowEmptyFailoverAnnotation)
				return nil, currentMasterName, false, fmt.Errorf("failover blocked: no ready replica holds any data, master %s last reported %d keys", currentMasterName, masterKeysLastSeen)
			}
		}
		// Prefer a replica that was in sync the last time that could be
		// established. Offsets alone do not rule out a replica that had
		// only just started resyncing when the master went away.
		tier := onlySynced(eligible, previouslySynced)
		candidate := electReplica(tier, currentMasterName)
		unsyncedPick := false // a replica that was not in sync (waitForUnsynced)
		if candidate == "" {
			tier = eligible
			candidate = electReplica(eligible, currentMasterName)
			unsyncedPick = candidate != ""
		}
		if _, ok := eligible[behindOf]; ok {
			candidate = behindOf // the replica that holds what the restarted master lost
		}
		if seeded := bootstrapSeededPod(c); needsElection && seeded != "" {
			// The very first election of a cluster bootstrapped from a
			// snapshot. Only one pod holds the restored data, and it is
			// the slowest to become Ready because it has to load it; the
			// others start empty and are Ready at once. Electing any of
			// those would make the seeded pod its replica and wipe the
			// snapshot it was just given.
			if v, ok := views[seeded]; !ok || !v.ready {
				return nil, currentMasterName, false, fmt.Errorf("waiting for %s, which holds the restored snapshot, to become ready before electing a master", seeded)
			}
			candidate = seeded
		}
		if candidate == "" {
			return nil, currentMasterName, false, fmt.Errorf("no ready pod available to elect as master")
		}
		// The master being replaced may still be running, and taking
		// writes that the promotion would discard -- after a force-delete,
		// until its replicas have left it: hold them first (fence.go).
		// Then pick the replica again, by what each holds now: the offsets
		// above were read one after the other at the start of the pass,
		// maybe while the master still streamed, and one read early looks
		// behind (#78). With the master held, or gone, they no longer move.
		heldOld := ""
		if needsFailover && behindOf == "" {
			last := previous[currentMasterName]
			// Nothing lets a replica that has not caught up with the old
			// master be promoted (#75): not one that was not in sync with
			// it, nor one marked in sync, for while the master is unready
			// its Synced stays what it was when it was last read, and the
			// replica's link may have broken since. If it still answers and
			// every replica is far behind it (in the middle of a full
			// resync, say, or cut off from it), none can catch up within
			// the fence's wait: holding its writes would only stall them,
			// every pass, to end in the hold below. So the fence looks first,
			// once it has found the engine there, without holding them.
			allowUnsynced := c.Annotations[kividbv1alpha1.AllowUnsyncedFailoverAnnotation] == "true"
			tooFar := ""
			near := func() bool {
				if allowUnsynced {
					return true
				}
				behind, far := r.farBehind(ctx, c, last, tier, currentMasterName)
				if far {
					tooFar = behind
				}
				return !far
			}
			picked := false
			var unread []string
			pick := func() *podView {
				picked = true
				candidate, unread = r.electLive(ctx, c, tier, currentMasterName, candidate)
				return views[candidate]
			}
			var paused, caughtUp bool
			var unfenced string
			heldOld, paused, caughtUp, unfenced = r.fenceOldMaster(ctx, c, last, near, pick)
			if tooFar != "" {
				if unsyncedPick {
					r.event(c, corev1.EventTypeWarning, "FailoverBlocked",
						"master %s is unavailable, but no replica was in sync with it, and none is near enough to catch up with it: no one is promoted, and its writes are not held, so it keeps serving if it can. To fail over anyway, losing the writes it acknowledged since that replica was last in sync, annotate the cluster %s=true",
						currentMasterName, kividbv1alpha1.AllowUnsyncedFailoverAnnotation)
					return nil, currentMasterName, false, heldBack("WaitingForReplica",
						fmt.Errorf("failover held: no replica was in sync with master %s, and %s. To fail over anyway, losing the writes it acknowledged since that replica was last in sync, annotate the cluster %s=true",
							currentMasterName, tooFar, kividbv1alpha1.AllowUnsyncedFailoverAnnotation))
				}
				r.event(c, corev1.EventTypeWarning, "FailoverBlocked",
					"master %s is unavailable but still answers, and no replica is near enough to catch up with it: no one is promoted, and its writes are not held, so it keeps serving if it can. To fail over anyway, losing the writes it acknowledged that the replica promoted lacks, annotate the cluster %s=true",
					currentMasterName, kividbv1alpha1.AllowUnsyncedFailoverAnnotation)
				return nil, currentMasterName, false, heldBack("WaitingForReplica",
					fmt.Errorf("failover held: master %s still answers, and %s. To fail over anyway, losing the writes it acknowledged that the replica promoted lacks, annotate the cluster %s=true",
						currentMasterName, tooFar, kividbv1alpha1.AllowUnsyncedFailoverAnnotation))
			}
			if !picked {
				// Not held, or a pause with no answer (it may have
				// landed): picked all the same, by what each holds now.
				pick()
			}
			if len(unread) > 0 && !caughtUp {
				// A replica that did not say what it holds may hold more than
				// the one picked, which would have it resynced away. Only a
				// replica that caught up with the held master is known to
				// hold everything: none can be ahead of it. Otherwise no one
				// is promoted on this pass, and the next asks again. That
				// need not end on its own: a replica the operator cannot
				// reach (a NetworkPolicy, a partition between nodes) stays
				// Ready, for its readiness goes from the kubelet on its own
				// node to its agent, not along the operator's path. So the
				// event says how long it has been held and what ends it, and
				// kividb.io/allow-unread-failover lets it go ahead without
				// the replicas that did not answer.
				unreadList := strings.Join(unread, ", ")
				if c.Annotations[kividbv1alpha1.AllowUnreadFailoverAnnotation] != "true" {
					held = true
					held, since := r.failoverHeld(c, currentMasterName)
					heldFor := held.Round(time.Second)
					r.unpauseWrites(ctx, c, heldOld) // nothing is promoted yet
					r.event(c, corev1.EventTypeWarning, "FailoverBlocked",
						"master %s is unavailable, but %s did not answer ROLE within %s and may hold more than %s; no one promoted, held for %s. If the operator cannot reach %s (a NetworkPolicy, a network partition), fix the network, delete its pod, or annotate the cluster %s=true to fail over without it",
						currentMasterName, unreadList, liveOffsetBudget, candidate, heldFor, unreadList, kividbv1alpha1.AllowUnreadFailoverAnnotation)
					return nil, currentMasterName, false, heldBack("WaitingForReplica",
						fmt.Errorf("failover held since %s: %s did not answer ROLE within %s and may hold more than %s", since.UTC().Format(time.RFC3339), unreadList, liveOffsetBudget, candidate))
				}
				log.Info("failing over without the replicas that did not answer", "unread", unread, "replica", candidate)
				r.event(c, corev1.EventTypeWarning, "FailoverForced",
					"master %s is unavailable; promoting %s without %s, which did not answer ROLE (%s is set): writes only %s held are lost. The annotation is removed once this failover has gone through",
					currentMasterName, candidate, unreadList, kividbv1alpha1.AllowUnreadFailoverAnnotation, unreadList)
			}
			if !allowUnsynced && !caughtUp && (paused || unsyncedPick && (heldOld != "" || !aofOff(tier, currentMasterName))) {
				// The replica picked has not caught up with the old master:
				// it was not in sync with it, or the fence held the master's
				// writes for it, whatever its Synced says, and it still did
				// not. Promoting it loses what the master acknowledged and
				// it lacks. The master keeps serving if it can, and the
				// replica its sync from it. A pause with no answer (it may
				// not have landed) still promotes a replica marked in sync,
				// so that a hung master can be failed away from.
				r.unpauseWrites(ctx, c, heldOld) // nothing is promoted yet
				if unsyncedPick {
					r.event(c, corev1.EventTypeWarning, "FailoverBlocked",
						"master %s is unavailable, but no replica was in sync with it, and %s has not caught up with it: no one is promoted, and its writes are no longer held, so it keeps serving if it can. To fail over anyway, losing the writes it acknowledged since %s was last in sync, annotate the cluster %s=true",
						currentMasterName, candidate, candidate, kividbv1alpha1.AllowUnsyncedFailoverAnnotation)
					return nil, currentMasterName, false, heldBack("WaitingForReplica",
						fmt.Errorf("failover held: no replica was in sync with master %s, and %s has not caught up with it. To fail over anyway, losing the writes it acknowledged since %s was last in sync, annotate the cluster %s=true",
							currentMasterName, candidate, candidate, kividbv1alpha1.AllowUnsyncedFailoverAnnotation))
				}
				r.event(c, corev1.EventTypeWarning, "FailoverBlocked",
					"master %s is unavailable, but %s has not caught up with it while its writes were held: no one is promoted, and its writes are no longer held, so it keeps serving if it can. To fail over anyway, losing the writes it acknowledged that %s lacks, annotate the cluster %s=true",
					currentMasterName, candidate, candidate, kividbv1alpha1.AllowUnsyncedFailoverAnnotation)
				return nil, currentMasterName, false, heldBack("WaitingForReplica",
					fmt.Errorf("failover held: %s has not caught up with master %s while its writes were held. To fail over anyway, losing the writes it acknowledged that %s lacks, annotate the cluster %s=true",
						candidate, currentMasterName, candidate, kividbv1alpha1.AllowUnsyncedFailoverAnnotation))
			}
			if unfenced != "" {
				r.event(c, corev1.EventTypeWarning, "FailoverUnfenced", "%s", unfenced)
			}
			if heldOld != "" {
				if err := r.recordFence(ctx, c, read, kividbv1alpha1.FencedMaster{Name: last.Name, PodIP: heldOld, RunID: last.RunID}); err != nil {
					r.unpauseWrites(ctx, c, heldOld) // nothing is promoted yet
					return nil, currentMasterName, false, fmt.Errorf("recording the fenced master %s before promoting %s: %w", currentMasterName, candidate, err)
				}
			}
		}

		if needsFailover && behindOf == "" && heldOld == "" && unsyncedPick && c.Annotations[kividbv1alpha1.AllowUnsyncedFailoverAnnotation] == "true" {
			log.Info("failing over to a replica that was not in sync", "replica", candidate)
			r.event(c, corev1.EventTypeWarning, "FailoverForced",
				"master %s does not answer, and no replica was in sync with it; promoting %s anyway (%s is set): the writes %s acknowledged since %s was last in sync are lost. The annotation is removed once this failover has gone through",
				currentMasterName, candidate, kividbv1alpha1.AllowUnsyncedFailoverAnnotation, currentMasterName, candidate)
		}
		log.Info("promoting pod to master", "pod", candidate, "reason", map[bool]string{true: "failover", false: "bootstrap"}[needsFailover])

		// Take the master label off the pod being failed away from *before*
		// promoting its replacement. That pod is usually still there (hung,
		// partitioned, crash-looping) and will come back believing it is a
		// master; if it still carried the label it would rejoin the master
		// Service next to the new master, and the next reconcile could pick
		// it as "the" master again and REPLICAOF the real one at it,
		// discarding every write taken since the failover.
		//
		// A master that restarted behind its replicas is still up and
		// taking writes, every one of which its resync from the new
		// master will discard. Hold them, as a planned switchover does,
		// from before the promotion until it is the new master's replica
		// and its clients have been sent there.
		fenced := ""
		if old, ok := views[currentMasterName]; ok && behindOf != "" {
			fenced = r.pauseWrites(ctx, c, old.pod, restartedMasterPause)
		}
		if old, ok := views[currentMasterName]; ok {
			if err := r.setRoleLabel(ctx, old.pod, kividbv1alpha1.RoleReplica); err != nil {
				if heldOld != "" {
					r.unpauseWrites(ctx, c, heldOld) // nothing is promoted yet
					c.Status.FencedMaster = nil
				}
				r.unpauseWrites(ctx, c, fenced)
				return nil, currentMasterName, false, fmt.Errorf("demoting %s: %w", currentMasterName, err)
			}
		}
		candidateIP := views[candidate].pod.Status.PodIP
		if err := r.agentFor(c).Promote(ctx, candidateIP); err != nil {
			// The promotion may have gone through all the same: the old
			// master's writes stay held, and the next pass finishes the
			// failover. Its pause ends by itself.
			return nil, currentMasterName, false, fmt.Errorf("promoting %s: %w", candidate, err)
		}
		if err := r.setRoleLabel(ctx, views[candidate].pod, kividbv1alpha1.RoleMaster); err != nil {
			// The promotion went through: do not leave the fenced master
			// for a pass that may come after its pause.
			r.demoteFencedMaster(ctx, c, candidateIP, port)
			return nil, currentMasterName, false, err
		}
		if fenced != "" {
			// Its pause lasts restartedMasterPause: if this fails, it ends
			// by itself, and the loop below asks again.
			old := views[currentMasterName]
			if err := r.agentFor(c).ReplicaOf(ctx, fenced, candidateIP, port); err != nil {
				log.Error(err, "pointing the restarted master at the new master", "pod", currentMasterName)
			} else {
				old.status = &agentapi.StatusResponse{Role: agentapi.RoleReplica, MasterHost: candidateIP, MasterPort: port,
					KeyCount: old.status.KeyCount, KeyCountKnown: old.status.KeyCountKnown, RunID: old.status.RunID}
				r.releaseDemotedMaster(ctx, c, fenced)
			}
		}
		switch {
		case behindOf != "":
			r.event(c, corev1.EventTypeWarning, "Failover", "master %s restarted behind its replicas; promoted %s", currentMasterName, candidate)
		case needsFailover:
			r.event(c, corev1.EventTypeWarning, "Failover", "master %s is unavailable; promoted %s", currentMasterName, candidate)
		}
		newMasterName = candidate
		failoverHappened = needsFailover
		if needsFailover && (c.Annotations[kividbv1alpha1.AllowUnreadFailoverAnnotation] == "true" ||
			c.Annotations[kividbv1alpha1.AllowUnsyncedFailoverAnnotation] == "true") {
			// One failover per annotation: left set, it would skip the
			// hold for an unread replica, or for a master no replica was in
			// sync with, on every later failover too.
			r.clearFailoverOverrides(ctx, c, read, failoverOverrides...)
		}
		// Refresh our view of the new master so downstream REPLICAOF checks
		// below see it as master rather than stale replica state, keeping its
		// key count: the empty-replica check above needs it if this new
		// master fails before a later pass reads it.
		stub := &agentapi.StatusResponse{Role: agentapi.RoleMaster}
		if st := views[candidate].status; st != nil {
			stub.KeyCount, stub.KeyCountKnown = st.KeyCount, st.KeyCountKnown
		}
		views[candidate].status = stub
	}

	var masterIP string
	if v, ok := views[newMasterName]; ok {
		masterIP = v.pod.Status.PodIP
	}

	// The master a failover holds the writes of -- on this pass, or on one
	// that could not make it a replica -- follows the master now, as in a
	// switchover: it takes no write when its pause ends, and its clients
	// are sent away. Only a master that is ready and says it is one.
	if v, ok := views[newMasterName]; ok && v.ready && v.status != nil && v.status.Role == agentapi.RoleMaster {
		if ip := r.demoteFencedMaster(ctx, c, masterIP, port); ip != "" {
			for _, v := range views {
				if v.status != nil && v.pod.Status.PodIP == ip {
					v.status = &agentapi.StatusResponse{Role: agentapi.RoleReplica, MasterHost: masterIP, MasterPort: port,
						KeyCount: v.status.KeyCount, KeyCountKnown: v.status.KeyCountKnown, RunID: v.status.RunID}
				}
			}
		}
	}

	var masterStatus *agentapi.StatusResponse
	if v, ok := views[newMasterName]; ok && v.ready {
		masterStatus = v.status
	}

	statuses := make([]kividbv1alpha1.KividbPodStatus, 0, len(pods))
	notSynced := map[string]string{} // why, for the rollout to report
	defer r.notSynced.Store(rolloutWaitKey(c), notSynced)
	for _, p := range pods {
		v := views[p.Name]
		role := kividbv1alpha1.RoleUnknown
		// Last observed: a pod that cannot be asked keeps what it last
		// reported. A master's offset, stream and run are how its restart
		// behind its replicas is recognised (regressedMaster), and its key
		// count how emptied replicas are (withoutEmptied); its address and
		// run are where, and to whom, a failover away from it holds its
		// writes (fenceOldMaster).
		last := previous[p.Name]
		offset, keys, replID, runID, inc := last.ReplicationOffset, last.Keys, last.ReplID, last.RunID, last.Incarnation
		podIP := last.PodIP
		synced := false
		if v.status != nil {
			offset, keys, replID, runID, inc = 0, v.status.KeyCount, "", v.status.RunID, incarnation(v.pod)
			podIP = p.Status.PodIP
		}

		switch {
		case p.Name == newMasterName:
			role = kividbv1alpha1.RoleMaster
			if err := r.setRoleLabel(ctx, v.pod, kividbv1alpha1.RoleMaster); err != nil {
				return nil, newMasterName, failoverHappened, err
			}
			if v.status != nil {
				offset = v.status.ReplicationOffset
				if v.status.Role == agentapi.RoleMaster {
					// The offset is "as master" only in the stream the
					// pod itself reports writing.
					replID = v.status.MasterReplID
				}
			}
			synced = v.ready && v.status != nil
		case v.ready && v.status != nil:
			role = kividbv1alpha1.RoleReplica
			offset = v.status.ReplicationOffset
			synced = replicaSynced(masterStatus, v.status, masterIP, port, previouslySynced[p.Name])
			if !synced {
				notSynced[p.Name] = whyNotSynced(masterStatus, v.status, masterIP, port)
			}
			if masterIP != "" && !followsMaster(v.status, masterIP, port) {
				if err := r.agentFor(c).ReplicaOf(ctx, p.Status.PodIP, masterIP, port); err != nil {
					log.Error(err, "failed to point replica at master", "pod", p.Name, "master", masterIP)
				} else if v.status.Role == agentapi.RoleMaster && v.status.RunID != "" && v.status.RunID == previous[p.Name].RunID {
					// A master demoted here that has kept running since it
					// was last recorded -- the one a failover replaced, back
					// -- may still be holding writes (fenceOldMaster). A pod
					// that has just started reports role master too (an
					// engine starts as one), with a new run: it holds
					// nothing, and its clients are left alone.
					r.releaseDemotedMaster(ctx, c, p.Status.PodIP)
				}
			}
			if err := r.setRoleLabel(ctx, v.pod, kividbv1alpha1.RoleReplica); err != nil {
				return nil, newMasterName, failoverHappened, err
			}
		default:
			replID = "" // not the master's entry
			// Not ready / agent unreachable: report unknown role until it
			// recovers. Its label is left alone unless it says "master" --
			// exactly one pod may carry that, see resolveCurrentMaster.
			if p.Labels[kividbv1alpha1.RoleLabel] == string(kividbv1alpha1.RoleMaster) {
				if err := r.setRoleLabel(ctx, v.pod, kividbv1alpha1.RoleReplica); err != nil {
					return nil, newMasterName, failoverHappened, err
				}
			}
		}

		statuses = append(statuses, kividbv1alpha1.KividbPodStatus{
			Name:              p.Name,
			Role:              role,
			Ready:             v.ready,
			ReplicationOffset: offset,
			Synced:            synced,
			Keys:              keys,
			ReplID:            replID,
			RunID:             runID,
			Incarnation:       inc,
			PodIP:             podIP,
		})
	}

	return statuses, newMasterName, failoverHappened, nil
}

// resolveCurrentMaster decides which pod the operator currently considers
// the master, before any health evaluation.
//
// The role label is the source of truth, and normally exactly one pod
// carries role=master. If none does -- the pod was force-deleted, its node
// died, or the StatefulSet recreated it from scratch -- fall back to the
// last-persisted status.masterPod. Without this, a fully vanished master
// pod looks identical to "fresh cluster, never had a master" (both have
// zero labeled pods), which would misclassify a real failover as a routine
// bootstrap: no failoverHappened signal, no status.lastFailoverTime, no
// PhaseFailingOver observability, even though a replica still gets
// promoted correctly either way.
//
// More than one labeled pod is not a state this version creates (a
// failover relabels the old master before promoting), but clusters that
// failed over under an older operator can be sitting in it. Then prefer
// the one status.masterPod names, i.e. the most recent decision that was
// actually persisted, then one that is Ready and really a master, and only
// then fall back to name order. Whichever pods lose are relabeled by
// reconcileRoles.
func resolveCurrentMaster(pods []corev1.Pod, views map[string]*podView, statusMaster string) string {
	var labeled []string
	for _, p := range pods {
		if p.Labels[kividbv1alpha1.RoleLabel] == string(kividbv1alpha1.RoleMaster) {
			labeled = append(labeled, p.Name)
		}
	}
	switch len(labeled) {
	case 0:
		return statusMaster
	case 1:
		return labeled[0]
	}
	for _, name := range labeled {
		if name == statusMaster {
			return name
		}
	}
	for _, name := range labeled {
		if v := views[name]; v.ready && v.status != nil && v.status.Role == agentapi.RoleMaster {
			return name
		}
	}
	return labeled[0]
}

// restartedMasterPause is how long a master that restarted behind its
// replicas has its writes held while the role moves away from it. The
// pause is lifted as soon as it is the new master's replica.
const restartedMasterPause = 10 * time.Second

// kividbContainerName is the engine's container in every pod.
const kividbContainerName = "kividb"

// regressedMaster recognises a master that restarted and lost writes its
// replicas still hold. last is the master pod's status from the previous
// reconcile; pod and st are the pod and what its agent reports now.
//
// It acts only on a restart of that same master. Offsets read from a
// master that has kept running are never taken as lost writes: two
// readings moments apart, one of them just after a promotion, or one
// taken in another stream, can disagree without a write being lost. (In
// the AKS run A3, a planned switchover was followed 0.3 s later by a
// failover on such a reading, which discarded 314 acknowledged writes.)
// So:
//   - last must have been recorded while the pod was the master: with an
//     agent that reports streams, in the stream it reported writing
//     (last.ReplID; cleared when the role moves);
//   - the engine must have restarted since: a new run_id, or, from an
//     agent that does not report one, a new pod or a container restart;
//   - it then lost writes if it went on with its stream from a lower
//     offset, or started a new stream (as an engine that was killed
//     does); one that went on from where it was (a clean stop) lost
//     nothing. So did one that went on from where it was under a new
//     ID, keeping the old one as master_replid2 (resumedStream).
//
// It returns the most caught-up replica that was in sync and has not been
// resynced from the restarted master yet (it is not following its current
// address with the link up), "" if there is none.
func regressedMaster(last kividbv1alpha1.KividbPodStatus, pod *corev1.Pod, st *agentapi.StatusResponse, views map[string]*podView, synced map[string]bool, port int32) (string, int64) {
	if last.Role != kividbv1alpha1.RoleMaster || last.ReplicationOffset <= 0 || !engineRestarted(last, pod, st) {
		return "", 0
	}
	streams := st.RunID != "" || st.MasterReplID != ""
	if streams && last.ReplID == "" {
		return "", 0 // no offset recorded as this stream's master to compare with
	}
	floor := st.ReplicationOffset
	newStream := streams && st.MasterReplID != last.ReplID
	switch {
	case newStream && resumedStream(last, st):
		return "", 0 // it went on from where it was, under a new ID
	case newStream:
		floor = 0 // a new stream: its offset is no position in the old one
	case st.ReplicationOffset >= last.ReplicationOffset:
		return "", 0 // it went on from where it was
	}
	best, bestOffset := "", floor
	for name, v := range views {
		if name == last.Name || !v.ready || v.status == nil || v.status.Role != agentapi.RoleReplica || !synced[name] {
			continue
		}
		if pod.Status.PodIP != "" && followsMaster(v.status, pod.Status.PodIP, port) && (v.status.MasterLinkUp == nil || *v.status.MasterLinkUp) {
			continue // already resynced from the restarted master: nothing left to save on it
		}
		if o := v.status.ReplicationOffset; o > bestOffset || (o == bestOffset && best != "" && name < best) {
			best, bestOffset = name, o
		}
	}
	// With the append-only file on, a killed engine reloads it but still
	// starts a new stream. If it acknowledged writes only once they were in
	// the file, a master holding at least as many keys as the replica is
	// kept: it may still have lost an overwrite or a delete, but nothing
	// says the replica holds more.
	if best != "" && newStream && aofHoldsAckedWrites(st) && st.KeyCountKnown {
		if b := views[best].status; b.KeyCountKnown && b.KeyCount <= st.KeyCount {
			return "", 0
		}
	}
	return best, bestOffset
}

// resumedStream reports whether st's master, under a new replication ID,
// holds the stream last was recorded in up to at least the offset
// recorded there. An engine that resumes from its saved replication point
// comes back with a new master_replid, keeps the old one as
// master_replid2, and sets second_repl_offset to the saved offset plus
// one: it holds the old stream through offset second_repl_offset - 1 (a
// replica at that offset continues from it, one past it is resynced in
// full), and its master_repl_offset starts there. last.ReplicationOffset
// is the master_repl_offset read from ROLE while the pod was that
// stream's master: the stream's length in bytes when last read, the same
// measure as the saved offset. So every write seen in the stream is held
// when second_repl_offset - 1 >= last.ReplicationOffset; one byte fewer
// and the master lacks the end of what was read. Its offset now, which
// goes on from the saved one, must not be below the recorded one either.
// An agent that does not report master_replid2 (before 0.7.2) counts as
// no, and the restart is taken as a new stream, as before.
func resumedStream(last kividbv1alpha1.KividbPodStatus, st *agentapi.StatusResponse) bool {
	return last.ReplID != "" && st.MasterReplID2 == last.ReplID &&
		st.SecondReplOffset-1 >= last.ReplicationOffset &&
		st.ReplicationOffset >= last.ReplicationOffset
}

// aofHoldsAckedWrites reports whether st's engine, killed, comes back
// from its append-only file with every write it acknowledged: the file is
// on, and the engine acknowledges a write only once its record is in it
// (aof-ack-after-write yes, from engine 1.2.0). An engine before 1.2.0
// acknowledges a write once it is queued for the file, so a kill loses the
// last few, which its replicas may hold. It also remembers whatever
// CONFIG SET gives a setting it does not know, so the setting is trusted
// only with the version. Anything not reported or not understood counts
// as no, and the master is failed away from as before.
func aofHoldsAckedWrites(st *agentapi.StatusResponse) bool {
	return st.AofEnabled && st.AofAckAfterWrite == "yes" && engineAtLeast(st.EngineVersion, 1, 2)
}

// engineAtLeast reports whether version, a kividb_version such as "1.2.0"
// or "1.2.0-rc7", is major.minor.0 or later. A pre-release counts as its
// release. An empty or unparsable version counts as older.
func engineAtLeast(version string, major, minor int) bool {
	core, _, _ := strings.Cut(version, "-")
	parts := strings.Split(core, ".")
	if len(parts) != 3 {
		return false
	}
	var n [3]int
	for i, p := range parts {
		if p == "" || strings.Trim(p, "0123456789") != "" {
			return false
		}
		v, err := strconv.Atoi(p)
		if err != nil {
			return false
		}
		n[i] = v
	}
	if n[0] != major {
		return n[0] > major
	}
	return n[1] >= minor
}

// podReplaced reports whether pod is another pod than the one last
// recorded under its name: a new UID. Nothing recorded is no.
func podReplaced(last kividbv1alpha1.KividbPodStatus, pod *corev1.Pod) bool {
	uid, _, _ := strings.Cut(last.Incarnation, "/")
	return uid != "" && pod.UID != "" && string(pod.UID) != uid
}

// engineRestarted reports whether pod's engine has restarted since last
// was recorded: its run_id changed or, when either reading has none (an
// agent before 0.7.0), the pod was recreated or its kividb container
// restarted. Nothing known either way is no restart.
func engineRestarted(last kividbv1alpha1.KividbPodStatus, pod *corev1.Pod, st *agentapi.StatusResponse) bool {
	if last.RunID != "" && st.RunID != "" {
		return last.RunID != st.RunID
	}
	now := incarnation(pod)
	return last.Incarnation != "" && now != "" && last.Incarnation != now
}

// incarnation identifies one run of pod's kividb container: the pod's UID
// and the container's restart count. "" when the pod has no UID.
func incarnation(pod *corev1.Pod) string {
	if pod.UID == "" {
		return ""
	}
	var restarts int32
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.Name == kividbContainerName {
			restarts = cs.RestartCount
		}
	}
	return string(pod.UID) + "/" + strconv.FormatInt(int64(restarts), 10)
}

// forgetMasterOffsets clears the recorded stream of the named pods'
// entries: after the master role has moved between them, neither entry's
// offset is a reading of the master it will be compared with.
func forgetMasterOffsets(statuses []kividbv1alpha1.KividbPodStatus, names ...string) {
	for i := range statuses {
		for _, n := range names {
			if statuses[i].Name == n {
				statuses[i].ReplID = ""
			}
		}
	}
}

// pauseWrites holds the writes of pod's engine for d (CLIENT PAUSE ...
// WRITE) and returns its address, or "" when that could not be done (the
// pause is best effort: the caller goes on without it).
func (r *KividbClusterReconciler) pauseWrites(ctx context.Context, c *kividbv1alpha1.KividbCluster, pod *corev1.Pod, d time.Duration) string {
	ip := pod.Status.PodIP
	if ip == "" {
		return ""
	}
	if _, err := r.agentFor(c).Exec(ctx, ip, "CLIENT", "PAUSE", strconv.FormatInt(d.Milliseconds(), 10), "WRITE"); err != nil {
		logf.FromContext(ctx).Info("could not hold the writes of the master being failed away from", "pod", pod.Name, "error", err.Error())
		return ""
	}
	return ip
}

// unpauseWrites lifts a pause set by pauseWrites ("" does nothing).
func (r *KividbClusterReconciler) unpauseWrites(ctx context.Context, c *kividbv1alpha1.KividbCluster, ip string) {
	if ip == "" {
		return
	}
	if _, err := r.agentFor(c).Exec(ctx, ip, "CLIENT", "UNPAUSE"); err != nil {
		logf.FromContext(ctx).Error(err, "lifting a write pause (it ends by itself)", "ip", ip)
	}
}

// followsMaster reports whether a replica is already configured to
// replicate from the master at masterIP:port. Agents before 0.4.0 always
// report master port 0 (they misread ROLE's integer port), so 0 means
// "unknown" here, not a mismatch.
func followsMaster(replica *agentapi.StatusResponse, masterIP string, port int32) bool {
	return replica.MasterHost == masterIP && (replica.MasterPort == 0 || replica.MasterPort == port)
}

// withoutEmptied returns views minus the pods whose agent positively
// reports holding no keys. A pod whose agent is unreachable or too old to
// report a key count stays in: nothing is known against it.
func withoutEmptied(views map[string]*podView) map[string]*podView {
	out := make(map[string]*podView, len(views))
	for name, v := range views {
		if v.status != nil && v.status.KeyCountKnown && v.status.KeyCount == 0 {
			continue
		}
		out[name] = v
	}
	return out
}

// failoverPool returns the replicas of views a failover may promote: when
// the master was last seen holding data, only those that still hold some,
// unless AllowEmptyFailoverAnnotation says otherwise.
func failoverPool(c *kividbv1alpha1.KividbCluster, views map[string]*podView, masterKeysLastSeen int64) map[string]*podView {
	if masterKeysLastSeen > 0 && c.Annotations[kividbv1alpha1.AllowEmptyFailoverAnnotation] != "true" {
		return withoutEmptied(views)
	}
	return views
}

// onlySynced returns the views of the pods marked in synced.
func onlySynced(views map[string]*podView, synced map[string]bool) map[string]*podView {
	out := make(map[string]*podView, len(views))
	for name, v := range views {
		if synced[name] {
			out[name] = v
		}
	}
	return out
}

// actualMasterOf returns the pod that demoted (a Ready pod reporting role
// replica) is replicating from, provided that pod belongs to this cluster,
// is Ready, and itself reports role master. Returns "" otherwise -- e.g.
// when demoted points at an address outside the cluster, or at a pod that
// is itself a replica (a cycle).
func actualMasterOf(views map[string]*podView, demoted string) string {
	host := views[demoted].status.MasterHost
	if host == "" {
		return ""
	}
	for name, v := range views {
		if name == demoted || v.pod.Status.PodIP != host {
			continue
		}
		if v.ready && v.status != nil && v.status.Role == agentapi.RoleMaster {
			return name
		}
	}
	return ""
}

func (r *KividbClusterReconciler) event(c *kividbv1alpha1.KividbCluster, eventType, reason, messageFmt string, args ...any) {
	if r.Recorder != nil {
		r.Recorder.Eventf(c, eventType, reason, messageFmt, args...)
	}
}

// failoverOverrides are the annotations that let one failover go ahead
// without what it would wait for otherwise.
var failoverOverrides = []string{kividbv1alpha1.AllowUnreadFailoverAnnotation, kividbv1alpha1.AllowUnsyncedFailoverAnnotation}

// clearFailoverOverrides removes the annotations names from c, once the
// failover they were set for has gone through, or the master they were set
// to fail away from is back. The patch goes through a copy, so the
// status this pass has not written yet is not replaced by the stored one.
// It has no lock, so it also lands after a newer pass's status write: c
// takes the new resourceVersion only if the stored status is still read.
// Otherwise c keeps its own, and its status write conflicts and comes back
// stale (writeStatus) rather than go over the newer status.
func (r *KividbClusterReconciler) clearFailoverOverrides(ctx context.Context, c *kividbv1alpha1.KividbCluster, read *kividbv1alpha1.KividbClusterStatus, names ...string) {
	stored := c.DeepCopy()
	patch := client.MergeFrom(stored.DeepCopy())
	for _, a := range names {
		delete(stored.Annotations, a)
	}
	if err := r.Client.Patch(ctx, stored, patch); err != nil {
		if !apierrors.IsNotFound(err) {
			logf.FromContext(ctx).Error(err, "removing the annotations", "annotations", names)
		}
		return
	}
	for _, a := range names {
		delete(c.Annotations, a)
	}
	if equality.Semantic.DeepEqual(stored.Status, *read) {
		c.ResourceVersion = stored.ResourceVersion
	}
}

// failoverHold is when the failover away from master was first held back
// for a replica that did not say what it holds.
type failoverHold struct {
	master string
	since  time.Time
}

// failoverHeld returns how long the failover of c away from master has been
// held back, and since when: the first pass that held it.
func (r *KividbClusterReconciler) failoverHeld(c *kividbv1alpha1.KividbCluster, master string) (time.Duration, time.Time) {
	key, now := c.Namespace+"/"+c.Name, r.now()
	if v, ok := r.failoverHolds.Load(key); ok && v.(*failoverHold).master == master {
		since := v.(*failoverHold).since
		return now.Sub(since), since
	}
	r.failoverHolds.Store(key, &failoverHold{master: master, since: now})
	return 0, now
}

// liveOffsetBudget is how long a failover gives the replicas, together,
// to say how much they hold when it picks the one to promote (electLive).
// They are asked at once, inside the old master's pause and before the
// catch-up: the pause (fencePause, 15 s at least) covers a pause call that
// took pauseCallTimeout, this, switchoverCatchUpTimeout and the promotion.
var liveOffsetBudget = time.Second

// liveOffsetRetry is how soon a replica whose read failed is asked again,
// within liveOffsetBudget.
var liveOffsetRetry = 50 * time.Millisecond

// electLive picks, among the ready pods of views other than exclude, the
// one that holds the most now: its replication offset asked for at this
// moment (ROLE), not the one the pass started from (#78). They are asked
// at once, and one whose read fails is asked again, until
// liveOffsetBudget is up. Pods that hold as much go by name; fallback when
// none answered. It also returns the pods that did not answer: what each
// of those holds now is not known -- the offset it had at the start of the
// pass is only a floor -- so it may be ahead of the one picked, and the
// caller decides whether that one may be promoted all the same.
func (r *KividbClusterReconciler) electLive(ctx context.Context, c *kividbv1alpha1.KividbCluster, views map[string]*podView, exclude, fallback string) (string, []string) {
	var names []string
	for name, v := range views {
		if name != exclude && v.ready {
			names = append(names, name)
		}
	}
	sort.Strings(names) // ties go by name: the first read keeps them
	type reading struct {
		offset int64
		ok     bool
	}
	readings := make([]reading, len(names))
	rctx, cancel := context.WithTimeout(ctx, liveOffsetBudget)
	defer cancel()
	var wg sync.WaitGroup
	for i, name := range names {
		wg.Add(1)
		go func(rd *reading, ip string) {
			defer wg.Done()
			for {
				if role, err := r.roleOf(rctx, c, ip); err == nil {
					rd.offset, rd.ok = role.offset, true
					return
				}
				select {
				case <-rctx.Done():
					return
				case <-time.After(liveOffsetRetry):
				}
			}
		}(&readings[i], views[name].pod.Status.PodIP)
	}
	wg.Wait()

	best, most := "", int64(-1)
	var unread []string
	atStart, now := map[string]int64{}, map[string]int64{}
	for i, name := range names {
		if st := views[name].status; st != nil {
			atStart[name] = st.ReplicationOffset
		}
		if !readings[i].ok {
			unread = append(unread, name)
			continue
		}
		now[name] = readings[i].offset
		if readings[i].offset > most {
			best, most = name, readings[i].offset
		}
	}
	logf.FromContext(ctx).Info("picked the replica to promote by what each holds now",
		"pick", best, "offsetsNow", now, "offsetsAtPassStart", atStart, "unread", unread)
	if best == "" {
		return fallback, unread
	}
	return best, unread
}

// electReplica picks the ready, non-excluded pod with the highest reported
// replication offset (most caught-up), breaking ties by name for
// determinism. Falls back to the first ready pod if no agent has reported
// a status yet (e.g. brand-new cluster where BGSAVE offsets are all 0).
func electReplica(views map[string]*podView, exclude string) string {
	var best string
	var bestOffset int64 = -1
	for name, v := range views {
		if name == exclude || !v.ready {
			continue
		}
		offset := int64(0)
		if v.status != nil {
			offset = v.status.ReplicationOffset
		}
		if best == "" || offset > bestOffset || (offset == bestOffset && name < best) {
			best = name
			bestOffset = offset
		}
	}
	return best
}

func (r *KividbClusterReconciler) setRoleLabel(ctx context.Context, pod *corev1.Pod, role kividbv1alpha1.NodeRole) error {
	if pod.Labels[kividbv1alpha1.RoleLabel] == string(role) {
		return nil
	}
	patch := client.MergeFrom(pod.DeepCopy())
	if pod.Labels == nil {
		pod.Labels = map[string]string{}
	}
	pod.Labels[kividbv1alpha1.RoleLabel] = string(role)
	return r.Client.Patch(ctx, pod, patch)
}
