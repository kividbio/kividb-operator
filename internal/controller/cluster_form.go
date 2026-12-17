package controller

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	kividbv1alpha1 "github.com/kividbio/kividb-operator/api/v1alpha1"
	"github.com/kividbio/kividb-operator/internal/agentapi"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
)

// Forming and looking after a sharded cluster. The engine does the
// failing over; the operator introduces nodes to each other, hands out the
// slots once, puts each shard's replicas behind its master, forgets node
// IDs a pod has replaced, and reports what it sees.

// shardPod is one of a sharded cluster's pods, with what its agent says.
type shardPod struct {
	pod    *corev1.Pod
	shard  int32
	index  int32
	ready  bool
	status *agentapi.ClusterStatusResponse // nil: not ready, or the agent did not answer
	// probe is what the agent of a pod that is not Ready yet, but whose
	// engine runs, answered: only the check for a master that restarted
	// with less than its replicas hold (shard_restart.go) looks at it. Such
	// a master is back, owning its slots, long before it is Ready.
	probe *agentapi.ClusterStatusResponse
}

func (p *shardPod) ip() string { return p.pod.Status.PodIP }

// seen is what the pod's agent answered: status, or for a pod that is not
// Ready, probe.
func (p *shardPod) seen() *agentapi.ClusterStatusResponse {
	if p.status != nil {
		return p.status
	}
	return p.probe
}

// probeTimeout bounds asking a pod that is not Ready: its engine may be
// hung.
const probeTimeout = 1500 * time.Millisecond

// engineRunning reports whether the pod's kividb container is running.
func engineRunning(pod *corev1.Pod) bool {
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.Name == kividbContainerName {
			return cs.State.Running != nil
		}
	}
	return false
}

// engineDead reports whether the pod's kividb container holds nothing in
// memory (#113): it never got one (the pod is unschedulable, or its
// container is still being created), it is not running (waiting, in
// CrashLoopBackOff or ImagePullBackOff say, or terminated), or it restarted
// within stuckPodGrace, since a crash loop runs for a moment between
// restarts. One that has run longer than that, not Ready or not, is alive.
func engineDead(pod *corev1.Pod) bool {
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.Name != kividbContainerName {
			continue
		}
		run := cs.State.Running
		// StartedAt is the node's clock, compared with the operator's: a node
		// clock more than stuckPodGrace ahead makes an old restart look
		// recent, and the engine dead. Rare enough to leave.
		return run == nil || (cs.RestartCount > 0 && time.Since(run.StartedAt.Time) < stuckPodGrace)
	}
	return true
}

func (p *shardPod) myself() (agentapi.ClusterNode, bool) {
	if p.status == nil {
		return agentapi.ClusterNode{}, false
	}
	return p.status.Myself()
}

// observeShardedPods asks every ready pod's agent for its view of the
// cluster, in parallel.
func (r *KividbClusterReconciler) observeShardedPods(ctx context.Context, c *kividbv1alpha1.KividbCluster, pods []corev1.Pod) []*shardPod {
	out := make([]*shardPod, 0, len(pods))
	for i := range pods {
		p := &pods[i]
		sp := &shardPod{pod: p, ready: isPodReady(p)}
		// Parsed as 32-bit numbers: a label or name that does not fit is
		// not one of ours, rather than one wrapped round to another shard.
		if s, err := strconv.ParseInt(p.Labels[ShardLabel], 10, 32); err == nil {
			sp.shard = int32(s)
		}
		if n, err := strconv.ParseInt(p.Name[len(shardStatefulSetName(c, sp.shard))+1:], 10, 32); err == nil {
			sp.index = int32(n)
		}
		out = append(out, sp)
	}
	var wg sync.WaitGroup
	sem := make(chan struct{}, 8)
	for _, sp := range out {
		if sp.ip() == "" || (!sp.ready && (!engineRunning(sp.pod) || sp.pod.DeletionTimestamp != nil)) {
			continue
		}
		wg.Add(1)
		go func(sp *shardPod) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			if !sp.ready {
				pctx, cancel := context.WithTimeout(ctx, probeTimeout)
				defer cancel()
				if st, err := r.agentFor(c).ClusterStatus(pctx, sp.ip()); err == nil && st.Enabled && st.MyID != "" {
					sp.probe = st
				}
				return
			}
			if st, err := r.agentFor(c).ClusterStatus(ctx, sp.ip()); err == nil && st.Enabled && st.MyID != "" {
				sp.status = st
			}
		}(sp)
	}
	wg.Wait()
	sort.Slice(out, func(i, j int) bool { return out[i].pod.Name < out[j].pod.Name })
	return out
}

// evenSlotRanges splits the slots into one contiguous range per shard, the
// remainder going one each to the first shards.
func evenSlotRanges(shards int) [][2]int {
	out := make([][2]int, shards)
	base, extra := agentapi.TotalSlots/shards, agentapi.TotalSlots%shards
	next := 0
	for i := range out {
		n := base
		if i < extra {
			n++
		}
		out[i] = [2]int{next, next + n - 1}
		next += n
	}
	return out
}

// announceName is the name a node announces to clients: its pod's DNS
// name under its shard's headless Service.
func announceName(c *kividbv1alpha1.KividbCluster, p *shardPod) string {
	return shardPodDNSName(c, p.shard, p.pod.Name)
}

// shardPodDNSName is pod's DNS name under its shard's headless Service. pod
// may be "$(POD_NAME)", for the pod template (shardPodTemplate).
func shardPodDNSName(c *kividbv1alpha1.KividbCluster, shard int32, pod string) string {
	return fmt.Sprintf("%s.%s.%s.svc", pod, shardHeadlessServiceName(c, shard), c.Namespace)
}

// clusterView is what the operator works from: the cluster as one node
// (the anchor) sees it, and which pod is which node.
type clusterView struct {
	anchor  *shardPod
	byID    map[string]*shardPod // node ID -> pod, from each pod's own MYID
	formed  bool                 // some node owns slots
	masters map[int32]*shardPod  // shard -> the pod that owns its slots
}

// buildView picks the anchor: a reachable pod that is a master owning
// slots (it knows the cluster best), else <cluster>-0-0, else any.
func buildView(c *kividbv1alpha1.KividbCluster, pods []*shardPod) clusterView {
	v := clusterView{byID: map[string]*shardPod{}, masters: map[int32]*shardPod{}}
	for _, p := range pods {
		if p.status == nil {
			continue
		}
		v.byID[p.status.MyID] = p
		if me, ok := p.myself(); ok && me.IsMaster() && me.SlotCount() > 0 {
			v.formed = true
			if cur, taken := v.masters[p.shard]; !taken || p.pod.Name < cur.pod.Name {
				v.masters[p.shard] = p
			}
			if v.anchor == nil {
				v.anchor = p
			}
		}
	}
	// A shard added by a change of the shard count owns nothing yet: its
	// master is its -0 pod, once that is up (the others wait, so the
	// choice never changes under them). Only a new shard's: in any other,
	// a master owning nothing is a pod whose volume was lost, and must
	// follow the shard's master (down, maybe, and failing over). A shard
	// made again with no slot anywhere in it counts as new too: one whose
	// removal finished, but whose status was lost before spec.shards was
	// raised back.
	if cl := c.Status.Cluster; cl != nil && cl.Rebalance != nil && cl.Shards > 0 {
		for _, p := range pods {
			if me, ok := p.myself(); ok && me.IsMaster() && (p.shard >= cl.Shards || !shardHoldsSlots(pods, p.shard)) && p.index == 0 && v.masters[p.shard] == nil {
				v.masters[p.shard] = p
			}
		}
	}
	if v.anchor == nil {
		for _, p := range pods {
			if p.status != nil && p.shard == 0 && p.index == 0 {
				v.anchor = p
			}
		}
	}
	if v.anchor == nil {
		for _, p := range pods {
			if p.status != nil {
				v.anchor = p
				break
			}
		}
	}
	return v
}

// shardHoldsSlots: a pod of shard s owns slots, or replicates a node that
// does in its own view (its master, down maybe, whose volume was lost), or
// did not answer (it may be the shard's master).
func shardHoldsSlots(pods []*shardPod, s int32) bool {
	for _, p := range pods {
		if p.shard != s {
			continue
		}
		me, ok := p.myself()
		if !ok {
			return true
		}
		if me.SlotCount() > 0 {
			return true
		}
		if m, known := p.status.Node(me.MasterID); me.MasterID != "" && known && m.SlotCount() > 0 {
			return true
		}
	}
	return false
}

// mustOwnNothing: the pod's node is a master owning no slots.
func mustOwnNothing(p *shardPod) bool {
	me, ok := p.myself()
	return ok && me.IsMaster() && me.SlotCount() == 0
}

// reconcileClusterTopology takes the next steps towards a formed, healthy
// cluster. It reports whether it did anything (so the caller looks again
// soon). Errors from single steps are logged and the rest carry on.
func (r *KividbClusterReconciler) reconcileClusterTopology(ctx context.Context, c *kividbv1alpha1.KividbCluster, pods []*shardPod, exposed map[string]exposure) (acted bool, err error) {
	log := logf.FromContext(ctx)
	var errs []error
	do := func(what string, f func() error) {
		acted = true
		if e := f(); e != nil {
			errs = append(errs, fmt.Errorf("%s: %w", what, e))
		}
	}
	port := int(getPort(c))

	// 1. Every node announces its stable DNS name to clients, or the
	// address of the Service a user exposed it through.
	for _, p := range pods {
		if p.status == nil {
			continue
		}
		if want := announceTarget(c, p, exposed); p.status.Hostname != want {
			do("announce "+p.pod.Name, func() error { return r.agentFor(c).ClusterAnnounce(ctx, p.ip(), want) })
		}
	}

	v := buildView(c, pods)
	if v.anchor == nil {
		return acted, errors.Join(errs...)
	}

	// 2. Introduce every node the anchor does not know, or knows at an old
	// address (a pod that came back with a new IP; after a cold restart,
	// all of them).
	for _, p := range pods {
		if p.status == nil || p == v.anchor {
			continue
		}
		seen, known := v.anchor.status.Node(p.status.MyID)
		if known && seen.IP == p.ip() && !seen.Has("noaddr") && !seen.Failed() {
			continue
		}
		if known && seen.Has("handshake") {
			continue
		}
		do("meet "+p.pod.Name, func() error { return r.agentFor(c).ClusterMeet(ctx, v.anchor.ip(), p.ip(), port) })
	}

	// 3. Hand out the slots, once: when no node owns any, every pod is up,
	// and the anchor knows them all.
	want := int(shardCount(c) * (c.Spec.Replicas + 1))
	if !v.formed {
		reachable := 0
		allKnown := true
		for _, p := range pods {
			if p.status == nil {
				continue
			}
			reachable++
			if n, ok := v.anchor.status.Node(p.status.MyID); !ok || n.Has("handshake") {
				allKnown = false
			}
		}
		if reachable == want && allKnown {
			ranges := evenSlotRanges(int(shardCount(c)))
			for _, p := range pods {
				if p.status == nil || p.index != 0 || int(p.shard) >= len(ranges) {
					continue
				}
				rg := ranges[p.shard]
				do(fmt.Sprintf("slots %d-%d to %s", rg[0], rg[1], p.pod.Name), func() error {
					return r.agentFor(c).ClusterAddSlots(ctx, p.ip(), [][2]int{rg})
				})
			}
			r.event(c, corev1.EventTypeNormal, "ClusterForming", "assigned the %d slots across %d shards", agentapi.TotalSlots, shardCount(c))
		}
		return acted, errors.Join(errs...)
	}

	// 3b. A replica must reach its own master. One that knows it at an old
	// address (it was down when the master moved, or came back on an old
	// volume) retries that address for ever: introduce them again.
	for _, p := range pods {
		master, ok := v.masters[p.shard]
		me, mine := p.myself()
		if !ok || master == p || master.status == nil || !mine || me.MasterID != master.status.MyID {
			continue
		}
		if seen, known := p.status.Node(master.status.MyID); known && (seen.IP != master.ip() || seen.Has("noaddr")) {
			do("meet "+master.pod.Name+" from "+p.pod.Name, func() error { return r.agentFor(c).ClusterMeet(ctx, p.ip(), master.ip(), port) })
		}
	}

	// 4. Each shard's other pods replicate its master: a pod that is a
	// master owning nothing (new, or its volume was replaced), or that
	// follows a node outside its shard.
	for _, p := range pods {
		master, ok := v.masters[p.shard]
		if p.status == nil || !ok || master == p {
			continue
		}
		me, _ := p.myself()
		masterID := master.status.MyID
		if me.MasterID == masterID {
			continue
		}
		if me.IsMaster() && me.SlotCount() > 0 {
			continue // a master in its own right: the engine's doing, not ours to undo
		}
		if me.MasterID != "" {
			if follows, ok := v.byID[me.MasterID]; ok && follows.shard == p.shard {
				continue // follows another node of its own shard
			}
		}
		if _, knows := p.status.Node(masterID); !knows {
			continue // not introduced yet: step 2 sees to it first
		}
		do("replicate "+p.pod.Name, func() error { return r.agentFor(c).ClusterReplicate(ctx, p.ip(), masterID) })
	}

	// 5. A pod that came back with a new node ID (its volume was lost)
	// leaves its old ID behind, failed, for good. Note it, and forget it on
	// every node that knows it, pass after pass until none does: the nodes
	// gossip it to each other, and a node that learns it again would bring
	// it back. Never a node that owns slots.
	if c.Status.Cluster == nil {
		c.Status.Cluster = &kividbv1alpha1.ClusterModeStatus{}
	}
	stale := map[string]bool{}
	for _, id := range c.Status.Cluster.StaleNodeIDs {
		stale[id] = true
	}
	for _, ps := range c.Status.Pods {
		for _, p := range pods {
			if p.pod.Name != ps.Name || p.status == nil || ps.NodeID == "" || ps.NodeID == p.status.MyID {
				continue
			}
			if old, known := v.anchor.status.Node(ps.NodeID); known && old.SlotCount() > 0 {
				r.event(c, corev1.EventTypeWarning, "StaleNodeOwnsSlots",
					"pod %s rejoined as node %s; its old node %s still owns slots, so it is not forgotten", p.pod.Name, p.status.MyID, ps.NodeID)
				continue
			}
			if !stale[ps.NodeID] {
				log.Info("pod rejoined with a new node ID; forgetting the old one", "pod", p.pod.Name, "old", ps.NodeID, "new", p.status.MyID)
				stale[ps.NodeID] = true
			}
		}
	}
	// Any other node that is none of the pods, owns nothing and is failed:
	// a pod removed by scaling the replicas down, or a node forgotten while
	// some pod was away and brought back by it (from its volume). Never a
	// node that belongs to a pod that exists -- one whose engine hangs, or
	// whose agent does not answer, is still that pod's node, and comes back
	// with it: such a node is recognised by the ID last seen on the pod, or
	// by the pod's address or announced name. And only once it has been so
	// for orphanNodeGrace, not on one pass's view.
	for id := range r.orphanNodes(c, pods, v, stale) {
		log.Info("a node that is none of the pods is still known; forgetting it", "node", id)
		stale[id] = true
	}

	// A pod that did not answer may still know an ID, and would gossip it
	// back: an ID leaves the list only when every pod answered and none
	// knows it.
	everyoneAnswered := true
	for _, q := range pods {
		if q.status == nil {
			everyoneAnswered = false
		}
	}
	var still []string
	for id := range stale {
		known := !everyoneAnswered
		for _, q := range pods {
			if q.status == nil || q.status.MyID == id {
				continue
			}
			if _, has := q.status.Node(id); !has {
				continue
			}
			known = true
			do("forget "+id+" on "+q.pod.Name, func() error { return r.agentFor(c).ClusterForget(ctx, q.ip(), id) })
		}
		if known {
			still = append(still, id)
		}
	}
	sort.Strings(still)
	c.Status.Cluster.StaleNodeIDs = still

	return acted, errors.Join(errs...)
}

// orphanNodeGrace is how long a node must have been known, failed and
// none of the pods before it is forgotten.
const orphanNodeGrace = 2 * time.Minute

// orphanNodes returns the nodes some pod knows that belong to no pod that
// exists, own no slots, are failed, and have been all of that for
// orphanNodeGrace (tracked in r.orphans; an operator restart starts the
// wait again). Nodes already in stale are left out.
//
// A node belongs to a pod by the node ID the pod reports, or last reported
// (status.pods[].nodeID, kept while its agent does not answer), or by its
// address: the pod's IP, or the name it announces. So a pod that is down,
// hung or unreachable never loses its node to this. Its node is forgotten
// only by the rule for a pod that came back as a different node (step 5),
// which needs the pod itself to answer with its new ID.
func (r *KividbClusterReconciler) orphanNodes(c *kividbv1alpha1.KividbCluster, pods []*shardPod, v clusterView, stale map[string]bool) map[string]bool {
	owned := map[string]bool{}
	addrs := map[string]bool{}
	for _, p := range pods {
		if p.status != nil {
			owned[p.status.MyID] = true
		}
		if ip := p.ip(); ip != "" {
			addrs[ip] = true
		}
		addrs[announceName(c, p)] = true
	}
	for _, ps := range c.Status.Pods {
		if ps.NodeID != "" {
			owned[ps.NodeID] = true
		}
	}
	// The address a user exposed a pod through is what it announces then.
	for _, p := range pods {
		if p.status != nil && p.status.Hostname != "" {
			addrs[p.status.Hostname] = true
		}
	}

	now := r.now()
	prefix := handoverKey(c, -1) + "/"
	seen := map[string]bool{}
	out := map[string]bool{}
	if v.anchor != nil {
		for _, q := range pods {
			if q.status == nil {
				continue
			}
			for _, n := range q.status.Nodes {
				if owned[n.ID] || stale[n.ID] || seen[n.ID] || !n.Failed() || n.SlotCount() > 0 || addrs[n.IP] || (n.Hostname != "" && addrs[n.Hostname]) {
					continue
				}
				seen[n.ID] = true
				at, _ := r.orphans.LoadOrStore(prefix+n.ID, now)
				if now.Sub(at.(time.Time)) >= orphanNodeGrace {
					out[n.ID] = true
				}
			}
		}
	}
	// Forget the waits of nodes that are no longer orphans.
	r.orphans.Range(func(k, _ any) bool {
		if key := k.(string); strings.HasPrefix(key, prefix) && !seen[strings.TrimPrefix(key, prefix)] {
			r.orphans.Delete(key)
		}
		return true
	})
	return out
}

// roleOf is the replication role a pod's node reports.
func roleOf(p *shardPod) kividbv1alpha1.NodeRole {
	me, ok := p.myself()
	switch {
	case !ok:
		return kividbv1alpha1.RoleUnknown
	case me.IsMaster():
		return kividbv1alpha1.RoleMaster
	default:
		return kividbv1alpha1.RoleReplica
	}
}

// labelShardedRoles keeps kividb.io/role in step with the engine, so the
// replicas Service follows failovers.
func (r *KividbClusterReconciler) labelShardedRoles(ctx context.Context, pods []*shardPod) {
	for _, p := range pods {
		if role := roleOf(p); role != kividbv1alpha1.RoleUnknown {
			if err := r.setRoleLabel(ctx, p.pod, role); err != nil {
				logf.FromContext(ctx).Error(err, "labelling pod", "pod", p.pod.Name)
			}
		}
	}
}

// shardedStatus fills the status from the pods' views, and returns the
// phase and the Ready condition's reason and message.
func shardedStatus(c *kividbv1alpha1.KividbCluster, pods []*shardPod) (kividbv1alpha1.ClusterPhase, string, string) {
	v := buildView(c, pods)
	shards := make([]kividbv1alpha1.ShardStatus, shardCount(c))
	for i := range shards {
		shards[i].Index = int32(i)
	}

	// A pod whose agent does not answer keeps the node ID it last
	// reported: the node is still that pod's (see orphanNodes).
	// So do its key count and engine run: how a master that restarted with
	// less than it had is recognised (shard_restart.go).
	last := map[string]kividbv1alpha1.KividbPodStatus{}
	for _, ps := range c.Status.Pods {
		last[ps.Name] = ps
	}
	c.Status.Pods = c.Status.Pods[:0]
	ready := 0
	for _, p := range pods {
		shard := p.shard
		prev := last[p.pod.Name]
		st := kividbv1alpha1.KividbPodStatus{Name: p.pod.Name, Role: roleOf(p), Ready: p.ready, Shard: &shard,
			NodeID: prev.NodeID, Keys: prev.Keys, RunID: prev.RunID, Incarnation: prev.Incarnation}
		if seen := p.seen(); seen != nil && seen.KeyCountKnown {
			st.Keys, st.RunID, st.Incarnation = seen.KeyCount, seen.RunID, incarnation(p.pod)
		}
		if p.status != nil {
			st.NodeID = p.status.MyID
			st.ReplicationOffset = p.status.ReplicationOffset
			st.Synced = shardHealthy(v, p)
		}
		if p.ready {
			ready++
		}
		c.Status.Pods = append(c.Status.Pods, st)
		if int(shard) < len(shards) {
			shards[shard].Pods = append(shards[shard].Pods, p.pod.Name)
			if p.ready {
				shards[shard].ReadyPods++
			}
		}
	}
	for s, m := range v.masters {
		if int(s) >= len(shards) {
			continue
		}
		me, _ := m.myself()
		shards[s].MasterPod = m.pod.Name
		shards[s].MasterNodeID = me.ID
		shards[s].Slots = me.Slots
	}
	// A shard whose master is down keeps its last known master, until
	// another pod takes over: that is how a failover is told from an
	// outage (noteShardFailovers), and where the slots were.
	for _, prev := range c.Status.Shards {
		if i := int(prev.Index); i < len(shards) && shards[i].MasterPod == "" && v.masters[prev.Index] == nil {
			shards[i].MasterPod, shards[i].MasterNodeID, shards[i].Slots = prev.MasterPod, prev.MasterNodeID, prev.Slots
		}
	}
	c.Status.Shards = shards
	c.Status.MasterPod = ""

	if v.anchor != nil {
		a := v.anchor.status
		var stale []string
		if c.Status.Cluster != nil {
			stale = c.Status.Cluster.StaleNodeIDs
		}
		var formed int32
		var rebalance *kividbv1alpha1.RebalanceStatus
		if c.Status.Cluster != nil {
			formed, rebalance = c.Status.Cluster.Shards, c.Status.Cluster.Rebalance
		}
		if formed == 0 && v.formed {
			// The shards whose masters own slots.
			for s, m := range v.masters {
				if mustOwnNothing(m) {
					continue
				}
				formed = max(formed, s+1)
			}
		}
		c.Status.Cluster = &kividbv1alpha1.ClusterModeStatus{
			State: a.State, SlotsAssigned: int32(a.SlotsAssigned), SlotsFail: int32(a.SlotsFail),
			KnownNodes: int32(a.KnownNodes), CurrentEpoch: a.CurrentEpoch, StaleNodeIDs: stale,
			Shards: formed, Rebalance: rebalance,
		}
	}

	want := int(shardCount(c) * (c.Spec.Replicas + 1))
	switch {
	case !v.formed || c.Status.Cluster == nil || c.Status.Cluster.SlotsAssigned < agentapi.TotalSlots:
		if ready < want {
			return kividbv1alpha1.PhaseProvisioning, "PodsNotReady", fmt.Sprintf("%d of %d pods ready", ready, want)
		}
		return kividbv1alpha1.PhaseProvisioning, "ClusterForming", "forming the cluster: introducing nodes and assigning slots"
	case c.Status.Cluster.State != "ok":
		return kividbv1alpha1.PhaseDegraded, "ClusterStateFail", fmt.Sprintf("cluster_state is %s (%d slots failed)", c.Status.Cluster.State, c.Status.Cluster.SlotsFail)
	}
	if rb := c.Status.Cluster.Rebalance; rb != nil {
		msg := fmt.Sprintf("changing from %d to %d shards: %s, %d moves done", rb.From, rb.To, rb.Phase, rb.MovesDone)
		if rb.Current != nil {
			msg += fmt.Sprintf(", moving %d slots from shard %d to %d", rb.Current.SlotCount, rb.Current.FromShard, rb.Current.ToShard)
		}
		if rb.LastError != "" {
			msg += "; last error: " + rb.LastError
		}
		return kividbv1alpha1.PhaseRebalancing, "Rebalancing", msg
	}
	if ready < want {
		return kividbv1alpha1.PhaseDegraded, "PodsNotReady", fmt.Sprintf("serving all slots; %d of %d pods ready", ready, want)
	}
	for _, sh := range shards {
		if v.masters[sh.Index] == nil {
			return kividbv1alpha1.PhaseDegraded, "ShardWithoutMaster", fmt.Sprintf("shard %d has no master owning slots", sh.Index)
		}
	}
	return kividbv1alpha1.PhaseRunning, "ClusterOK", fmt.Sprintf("%d shards, all %d slots served, %d pods ready", len(shards), agentapi.TotalSlots, ready)
}

// plannedHandover is a CLUSTER FAILOVER the operator asked a shard for:
// from which master, and when.
type plannedHandover struct {
	from string
	at   time.Time
}

// plannedHandoverWindow is how long after a handover was asked for a
// move of the shard's master is taken as that handover. The engine
// completes one within seconds or gives it up (5 s), and the operator asks
// again every failoverRetry.
const plannedHandoverWindow = 2 * time.Minute

// promotedPod is the pod the ShardPromoteAnnotation on c names, if it was
// set within plannedHandoverWindow of now.
func promotedPod(c *kividbv1alpha1.KividbCluster, now time.Time) string {
	pod, at, ok := strings.Cut(c.Annotations[kividbv1alpha1.ShardPromoteAnnotation], " ")
	if !ok {
		return ""
	}
	t, err := time.Parse(time.RFC3339, at)
	if err != nil || now.Sub(t) > plannedHandoverWindow || t.Sub(now) > plannedHandoverWindow {
		return ""
	}
	return pod
}

// noteShardFailovers records a shard whose master moved to another pod,
// unless the move was asked for: a step-down (the operator's handover,
// for a rollout, a DbOps restart or a deleted master's pod), or the
// console's Promote. A planned move is often seen only once the old
// master's pod is gone (deleted, or replaced by a new one without the
// annotation): what the operator asked for is remembered for a while.
func (r *KividbClusterReconciler) noteShardFailovers(c *kividbv1alpha1.KividbCluster, before []kividbv1alpha1.ShardStatus, pods []*shardPod) {
	prev := map[int32]string{}
	for _, s := range before {
		prev[s.Index] = s.MasterPod
	}
	planned := map[string]bool{}
	for _, p := range pods {
		planned[p.pod.Name] = p.pod.Annotations[StepDownAnnotation] == "true" || p.pod.DeletionTimestamp != nil
	}
	now := r.now()
	promoted := promotedPod(c, now)
	for _, s := range c.Status.Shards {
		// A shard owning no slots (one just added) has nothing to fail over.
		if old := prev[s.Index]; old != "" && s.MasterPod != "" && old != s.MasterPod && len(s.Slots) > 0 {
			if h, ok := r.handedOver.Load(handoverKey(c, s.Index)); ok {
				if ph := h.(plannedHandover); ph.from == old && now.Sub(ph.at) <= plannedHandoverWindow {
					planned[old] = true
				}
			}
			if planned[old] || promoted == s.MasterPod {
				r.event(c, corev1.EventTypeNormal, "ShardSwitchover", "shard %d: master moved from %s to %s, as asked", s.Index, old, s.MasterPod)
				continue
			}
			now := metav1.Now()
			c.Status.LastFailoverTime = &now
			r.event(c, corev1.EventTypeWarning, "ShardFailover", "shard %d: master moved from %s to %s", s.Index, old, s.MasterPod)
		}
	}
}
