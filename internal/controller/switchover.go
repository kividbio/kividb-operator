package controller

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	kividbv1alpha1 "github.com/kividbio/kividb-operator/api/v1alpha1"
	"github.com/kividbio/kividb-operator/internal/agentapi"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
)

// A planned switchover in a replicated (not sharded) cluster: the master
// role moves from a live master to one of its replicas without losing an
// acknowledged write. kividb has no FAILOVER command (it answers "ERR
// FAILOVER is not supported"), so the operator runs the steps Redis's
// FAILOVER runs itself:
//
//  1. CLIENT PAUSE <ms> WRITE on the old master: from here on it
//     acknowledges no write. Reads go on. The pause has a timeout of its
//     own, so an operator that dies half-way leaves a master that resumes
//     by itself.
//  2. Wait until the target's applied offset equals the old master's,
//     which no longer moves, with the target's link to it up. A write that
//     slipped past the pause check just as the pause began shows up as the
//     master's offset moving, and is waited for too.
//  3. REPLICAOF NO ONE on the target. It keeps the old master's offset and
//     replication ID, so the other replicas continue from it.
//  4. REPLICAOF <target> on the old master: it now refuses writes.
//  5. The master label moves: onto the target first, then off the old
//     master, so the master Service is never without an endpoint.
//  6. The other replicas are pointed at the target.
//  7. The old master's clients are disconnected (CLIENT KILL TYPE normal),
//     so they reconnect through the master Service to the new master
//     instead of being answered READONLY, and the pause is lifted.
//
// If the target does not catch up within switchoverCatchUpTimeout, nothing
// has changed but a few seconds of paused writes: the pause is lifted, the
// old master stays the master, and the attempt is reported.

var (
	// switchoverCatchUpTimeout bounds how long writes are held on the old
	// master while the target catches up. A replica in sync is milliseconds
	// behind; one that is not caught up in this long is not in sync.
	switchoverCatchUpTimeout = 5 * time.Second
	// switchoverPoll is how often the offsets are compared meanwhile.
	switchoverPoll = 20 * time.Millisecond
	// switchoverRetryAfter is how long after an aborted switchover the
	// next one is tried, doubled with each abort in a row up to
	// switchoverRetryMax (switchoverWait). Every attempt holds writes for
	// up to the pause call and the catch-up timeout.
	switchoverRetryAfter = 30 * time.Second
	switchoverRetryMax   = 10 * time.Minute
	// switchoverUrgentRetryAfter is the least time between tries for a
	// master being deleted, which has only its preStop hold to wait in.
	switchoverUrgentRetryAfter = 2 * time.Second
	// switchoverPauseMargin is how much longer than the pause call and the
	// catch-up the pause lasts, for the promotion and the relabelling that
	// follow (switchoverPause). The pause is lifted as soon as they are
	// done.
	switchoverPauseMargin = 5 * time.Second
)

// SwitchoverCondition is set False, with reason Aborted, while switchovers
// of a cluster keep being aborted, and removed once one goes through.
const SwitchoverCondition = "Switchover"

// switchoverPause is how long a switchover holds the master's writes. The
// engine counts the pause from the request, and since kividb 1.2.1 may
// spend up to 5 s of it waiting out a write in progress before it answers
// (kividbio/kividb#629), up to the call's pauseCallTimeout; the target,
// which has that write to apply too, then has switchoverCatchUpTimeout to
// catch up; and the margin covers the promotion and the re-pointing of the
// old master after that (#82).
func switchoverPause() time.Duration {
	return pauseCallTimeout + switchoverCatchUpTimeout + switchoverPauseMargin
}

// switchoverAborts is how many switchovers of a cluster were aborted in a
// row, from which master, and when the last one was.
type switchoverAborts struct {
	n      int
	master string
	at     time.Time
}

// switchoverNotWanted forgets the aborted switchovers of c and takes its
// Switchover condition away: none is wanted any more (the step-down was
// cancelled, the rollout no longer needs one), or the master is another
// pod now. A later one is a new request, not a retry to wait for (#82).
func (r *KividbClusterReconciler) switchoverNotWanted(c *kividbv1alpha1.KividbCluster) {
	r.switchovers.Delete(switchoverKey(c))
	removeCondition(&c.Status.Conditions, SwitchoverCondition)
}

// switchoverWait is how long after its n-th aborted switchover in a row a
// cluster waits before the next: switchoverRetryAfter, doubled with each
// abort up to switchoverRetryMax, so that a workload whose writes keep a
// pause from taking hold is not held up every 30 s for good; for a master
// being deleted, switchoverUrgentRetryAfter.
func switchoverWait(n int, urgent bool) time.Duration {
	if urgent {
		return switchoverUrgentRetryAfter
	}
	d := switchoverRetryAfter
	for i := 1; i < n && d < switchoverRetryMax; i++ {
		d *= 2
	}
	return min(d, switchoverRetryMax)
}

// switchoverRequest says why a switchover is wanted, and to whom.
type switchoverRequest struct {
	// reason is for the event: "rollout", "step-down", "requested", "the
	// master pod is being deleted".
	reason string
	// preferred is the replica asked for (the switchover-to annotation);
	// "" picks the most caught-up replica in sync.
	preferred string
	// urgent skips the wait after an aborted attempt: the master is going
	// away whether or not the role moves.
	urgent bool
}

// replicationRole is what ROLE says about a pod.
type replicationRole struct {
	master bool
	offset int64
	host   string // a replica's master
	linkUp bool   // a replica's link to its master is up ("connected")
}

// roleOf asks the pod at ip for ROLE.
func (r *KividbClusterReconciler) roleOf(ctx context.Context, c *kividbv1alpha1.KividbCluster, ip string) (replicationRole, error) {
	reply, err := r.agentFor(c).Exec(ctx, ip, "ROLE")
	if err != nil {
		return replicationRole{}, err
	}
	return parseRole(reply)
}

// parseRole reads a ROLE reply: ["master", offset, [...]] or
// ["slave", host, port, state, offset].
func parseRole(reply *agentapi.ExecResponse) (replicationRole, error) {
	if reply == nil || len(reply.Array) == 0 {
		return replicationRole{}, fmt.Errorf("empty ROLE reply")
	}
	a := reply.Array
	switch a[0].Str {
	case "master":
		out := replicationRole{master: true}
		if len(a) > 1 {
			out.offset = a[1].Int
		}
		return out, nil
	case "slave", "replica":
		if len(a) < 5 {
			return replicationRole{}, fmt.Errorf("short ROLE reply from a replica")
		}
		return replicationRole{host: a[1].Str, linkUp: a[3].Str == "connected", offset: a[4].Int}, nil
	}
	return replicationRole{}, fmt.Errorf("ROLE: unknown role %q", a[0].Str)
}

// switchoverTarget picks the replica to hand over to: the preferred one if
// it is eligible, else the most caught-up eligible one. Eligible is a
// Ready replica, in sync, that is not being deleted.
func switchoverTarget(byName map[string]*corev1.Pod, statuses []kividbv1alpha1.KividbPodStatus, masterPod, preferred string) (*corev1.Pod, error) {
	var target *corev1.Pod
	var targetOffset int64
	for _, s := range statuses {
		p := byName[s.Name]
		if s.Name == masterPod || p == nil || p.DeletionTimestamp != nil || !s.Ready || !s.Synced || s.Role != kividbv1alpha1.RoleReplica {
			continue
		}
		if preferred != "" && s.Name == preferred {
			return p, nil
		}
		if target == nil || s.ReplicationOffset > targetOffset || (s.ReplicationOffset == targetOffset && s.Name < target.Name) {
			target, targetOffset = p, s.ReplicationOffset
		}
	}
	if preferred != "" {
		return nil, fmt.Errorf("%s is not a Ready replica in sync with %s", preferred, masterPod)
	}
	if target == nil {
		return nil, fmt.Errorf("no replica is in sync to take over from %s", masterPod)
	}
	return target, nil
}

// errSwitchoverDeferred: an earlier attempt was aborted a moment ago.
var errSwitchoverDeferred = errors.New("a switchover was aborted a moment ago; trying again later")

func switchoverKey(c *kividbv1alpha1.KividbCluster) string { return c.Namespace + "/" + c.Name }

// switchover hands the master role from masterPod to a replica in sync, as
// described at the top of this file, and returns the new master's name.
// When it returns an error, masterPod is still the master and accepts
// writes again.
func (r *KividbClusterReconciler) switchover(ctx context.Context, c *kividbv1alpha1.KividbCluster, pods []corev1.Pod, statuses []kividbv1alpha1.KividbPodStatus, masterPod string, req switchoverRequest) (string, error) {
	log := logf.FromContext(ctx)
	r.switchoverAsked.Store(switchoverKey(c), struct{}{}) // asked for on this pass (reconcileRoleChanges)
	byName := make(map[string]*corev1.Pod, len(pods))
	for i := range pods {
		byName[pods[i].Name] = &pods[i]
	}
	old, ok := byName[masterPod]
	if !ok {
		return "", fmt.Errorf("master pod %s not found", masterPod)
	}
	target, err := switchoverTarget(byName, statuses, masterPod, req.preferred)
	if err != nil {
		return "", err
	}
	if v, ok := r.switchovers.Load(switchoverKey(c)); ok {
		switch a := v.(*switchoverAborts); {
		case a.master != masterPod:
			r.switchoverNotWanted(c) // aborted from another master
		case r.now().Sub(a.at) < switchoverWait(a.n, req.urgent):
			return "", errSwitchoverDeferred
		}
	}
	oldIP, targetIP, port := old.Status.PodIP, target.Status.PodIP, getPort(c)

	// The target must be following the old master, with its link up,
	// before writes are held for it.
	if t, err := r.roleOf(ctx, c, targetIP); err != nil {
		return "", fmt.Errorf("reading the role of %s: %w", target.Name, err)
	} else if t.master || t.host != oldIP || !t.linkUp {
		return "", fmt.Errorf("%s is not replicating from %s with its link up", target.Name, masterPod)
	}

	log.Info("switchover: pausing writes on the master until the replica has caught up", "from", masterPod, "to", target.Name, "reason", req.reason)
	pauseMs := strconv.FormatInt(switchoverPause().Milliseconds(), 10)
	paused := true
	unpause := func() {
		if !paused {
			return
		}
		if _, err := r.agentFor(c).Exec(ctx, oldIP, "CLIENT", "UNPAUSE"); err != nil {
			log.Error(err, "switchover: lifting the write pause (it ends by itself)", "pod", masterPod)
		}
	}
	abort := func(why string) (string, error) {
		unpause()
		a := &switchoverAborts{n: 1, master: masterPod, at: r.now()}
		if v, ok := r.switchovers.Load(switchoverKey(c)); ok && v.(*switchoverAborts).master == masterPod {
			a.n = v.(*switchoverAborts).n + 1
		}
		r.switchovers.Store(switchoverKey(c), a)
		setCondition(&c.Status.Conditions, metav1.Condition{
			Type:   SwitchoverCondition,
			Status: metav1.ConditionFalse,
			Reason: "Aborted",
			Message: fmt.Sprintf("moving the master role from %s to %s (%s) was aborted %d time(s) in a row, the last time because %s; the next try in %s",
				masterPod, target.Name, req.reason, a.n, why, switchoverWait(a.n, req.urgent).Round(time.Second)),
			ObservedGeneration: c.Generation,
		})
		r.event(c, corev1.EventTypeWarning, "SwitchoverAborted",
			"did not move the master role from %s to %s (%s): %s; writes go on on %s, which stays the master",
			masterPod, target.Name, req.reason, why, masterPod)
		return "", fmt.Errorf("switchover from %s to %s aborted: %s", masterPod, target.Name, why)
	}

	reply, err := r.agentFor(c).ExecWithin(ctx, pauseCallTimeout, oldIP, "CLIENT", "PAUSE", pauseMs, "WRITE")
	switch {
	case err == nil:
	case reply != nil && pauseUnsupported(err):
		// An engine without CLIENT PAUSE ... WRITE. Hand over without it,
		// as earlier operators did, and say what that costs.
		paused = false
		r.event(c, corev1.EventTypeWarning, "SwitchoverWithoutPause",
			"%s does not know CLIENT PAUSE ... WRITE (%v). Moving the master role to %s without holding writes; a write acknowledged by %s during the next moments can be lost. Upgrade the engine to make switchovers lossless.",
			masterPod, err, target.Name, masterPod)
	default:
		// No answer -- an agent error or a timeout, which is also what an
		// agent before 0.7.1 gives for a pause that waits out a write; the
		// pause may have taken hold all the same, and is lifted -- or a
		// refusal from an engine that pauses, but could not just then:
		// since kividb 1.2.1, while a write in progress does not finish
		// (kividbio/kividb#629); LOADING, BUSY. That engine took its pause
		// back, and an UNPAUSE would lift someone else's. Handing over
		// without the pause would promote the target before it caught up,
		// and lose that write: try again later (#81).
		if reply != nil {
			paused = false
		}
		return abort(fmt.Sprintf("could not pause its writes: %v", err))
	}

	started := time.Now()
	var offset int64
	if paused {
		caughtUp, at, why := r.waitCaughtUp(ctx, c, oldIP, targetIP, false)
		if !caughtUp {
			return abort(why)
		}
		offset = at
	}

	if err := r.agentFor(c).Promote(ctx, targetIP); err != nil {
		return abort(fmt.Sprintf("promoting %s: %v", target.Name, err))
	}
	if err := r.agentFor(c).ReplicaOf(ctx, oldIP, targetIP, port); err != nil {
		// Two masters now, the old one still paused and holding every
		// write: give the target its old role back.
		if rerr := r.agentFor(c).ReplicaOf(ctx, targetIP, oldIP, port); rerr != nil {
			log.Error(rerr, "switchover: turning the target back into a replica", "pod", target.Name)
		}
		return abort(fmt.Sprintf("pointing %s at %s: %v", masterPod, target.Name, err))
	}
	r.switchovers.Delete(switchoverKey(c))
	removeCondition(&c.Status.Conditions, SwitchoverCondition)

	// The target carries the label first: the master Service then always
	// has an endpoint, and the one it gains already takes writes.
	if err := r.setRoleLabel(ctx, target, kividbv1alpha1.RoleMaster); err != nil {
		log.Error(err, "switchover: labelling the new master (the next pass adopts it)", "pod", target.Name)
	}
	if err := r.setRoleLabel(ctx, old, kividbv1alpha1.RoleReplica); err != nil {
		log.Error(err, "switchover: relabelling the old master", "pod", masterPod)
	}
	for _, s := range statuses {
		p := byName[s.Name]
		if p == nil || p == old || p == target || p.DeletionTimestamp != nil || !s.Ready || p.Status.PodIP == "" {
			continue
		}
		if err := r.agentFor(c).ReplicaOf(ctx, p.Status.PodIP, targetIP, port); err != nil {
			log.Error(err, "switchover: pointing a replica at the new master (the next pass retries)", "pod", p.Name)
		}
	}
	if paused {
		// Disconnected rather than answered READONLY: most clients do not
		// reconnect on READONLY, and would keep writing to a replica.
		if _, err := r.agentFor(c).Exec(ctx, oldIP, "CLIENT", "KILL", "TYPE", "normal"); err != nil {
			log.V(1).Info("switchover: disconnecting the old master's clients", "pod", masterPod, "error", err.Error())
		}
	}
	unpause()
	// The status written after this pass was read before the role moved:
	// the old master's offset there is no reading of the new one.
	forgetMasterOffsets(statuses, masterPod, target.Name)

	if paused {
		r.event(c, corev1.EventTypeNormal, "Switchover",
			"moved the master role from %s to %s (%s); writes were held on %s for %s until %s had applied everything up to offset %d",
			masterPod, target.Name, req.reason, masterPod, time.Since(started).Round(time.Millisecond), target.Name, offset)
	} else {
		r.event(c, corev1.EventTypeNormal, "Switchover", "moved the master role from %s to %s (%s)", masterPod, target.Name, req.reason)
	}
	return target.Name, nil
}

// waitCaughtUp waits, for at most switchoverCatchUpTimeout, until the
// replica at targetIP has applied everything the (paused) master at oldIP
// has: the master's offset read before and after the replica's is the
// same, and the replica's is not below it, with its link up. It returns
// that offset, or why it gave up. With stopIfMasterGone, it gives up as
// soon as the master does not answer: a master that has stopped takes no
// more writes, so there is nothing more to wait for.
func (r *KividbClusterReconciler) waitCaughtUp(ctx context.Context, c *kividbv1alpha1.KividbCluster, oldIP, targetIP string, stopIfMasterGone bool) (bool, int64, string) {
	deadline := time.Now().Add(switchoverCatchUpTimeout)
	why := "no answer yet"
	for {
		m1, err := r.roleOf(ctx, c, oldIP)
		switch {
		case err != nil:
			why = fmt.Sprintf("reading the master's offset: %v", err)
			if stopIfMasterGone {
				return false, 0, "the master stopped answering: " + err.Error()
			}
		case !m1.master:
			return false, 0, "the old master is no longer a master"
		default:
			t, terr := r.roleOf(ctx, c, targetIP)
			m2, merr := r.roleOf(ctx, c, oldIP)
			switch {
			case terr != nil:
				why = fmt.Sprintf("reading the replica's offset: %v", terr)
			case merr != nil:
				why = fmt.Sprintf("reading the master's offset: %v", merr)
				if stopIfMasterGone {
					return false, 0, "the master stopped answering: " + merr.Error()
				}
			case t.master || t.host != oldIP:
				return false, 0, "the replica no longer replicates from the master"
			case !t.linkUp:
				why = "the replica's link to the master is down"
			case m1.offset != m2.offset:
				why = "the master's offset is still moving"
			case t.offset < m2.offset:
				why = fmt.Sprintf("the replica is at offset %d, the master at %d", t.offset, m2.offset)
			default:
				return true, m2.offset, ""
			}
		}
		if time.Now().After(deadline) {
			return false, 0, fmt.Sprintf("not caught up within %s (%s)", switchoverCatchUpTimeout, why)
		}
		select {
		case <-ctx.Done():
			return false, 0, ctx.Err().Error()
		case <-time.After(switchoverPoll):
		}
	}
}

// SwitchoverToAnnotation, on a KividbCluster, asks for the master role to
// move to the named pod (a replica in sync) with a lossless switchover.
// The operator removes it once that pod is the master, or when it cannot
// be (the pod does not exist); the GUI's promote action sets it.
const SwitchoverToAnnotation = "kividb.io/switchover-to"

// handoverReason says whether, and why, the master should hand its role
// over now: it is being deleted, a step-down was asked for on its pod, or
// a switchover to a given pod was asked for on the cluster.
func handoverReason(c *kividbv1alpha1.KividbCluster, master *corev1.Pod) (switchoverRequest, bool) {
	switch {
	case master.DeletionTimestamp != nil:
		return switchoverRequest{reason: "the master pod is being deleted", urgent: true}, true
	case c.Annotations[SwitchoverToAnnotation] != "" && c.Annotations[SwitchoverToAnnotation] != master.Name:
		return switchoverRequest{reason: "requested", preferred: c.Annotations[SwitchoverToAnnotation]}, true
	case master.Annotations[StepDownAnnotation] == "true":
		return switchoverRequest{reason: "step-down"}, true
	}
	return switchoverRequest{}, false
}
