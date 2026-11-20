package controller

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	kividbv1alpha1 "github.com/kividbio/kividb-operator/api/v1alpha1"
	"github.com/kividbio/kividb-operator/internal/agentapi"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const testTokenKey = "tok"

// tokenAgents are agents, by pod IP, that each take one token only (what
// their mounted auth Secret holds), and answer /status.
type tokenAgents struct {
	mu     sync.Mutex
	accept map[string]string // pod IP -> the token it takes
	sent   map[string][]string
}

func newTokenAgents() *tokenAgents {
	return &tokenAgents{accept: map[string]string{}, sent: map[string][]string{}}
}

func (a *tokenAgents) set(token string, ips ...string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, ip := range ips {
		a.accept[ip] = token
	}
}

func (a *tokenAgents) RoundTrip(req *http.Request) (*http.Response, error) {
	ip := strings.Split(req.URL.Host, ":")[0]
	a.mu.Lock()
	want, ok := a.accept[ip]
	a.sent[ip] = append(a.sent[ip], strings.TrimPrefix(req.Header.Get("Authorization"), "Bearer "))
	a.mu.Unlock()
	if !ok {
		return nil, fmt.Errorf("no agent at %s", ip)
	}
	if !agentapi.TokenMatches(req, want) {
		return &http.Response{StatusCode: http.StatusUnauthorized, Body: io.NopCloser(strings.NewReader(`{"error":"missing or wrong agent token"}`)), Header: http.Header{}}, nil
	}
	return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(`{"role":"master"}`)), Header: http.Header{}}, nil
}

func tokenCluster(namespace, name, uid string) *kividbv1alpha1.KividbCluster {
	c := testCluster(name)
	c.Namespace = namespace
	c.UID = types.UID(uid)
	return c
}

func tokenPod(c *kividbv1alpha1.KividbCluster, name, ip string) corev1.Pod {
	return corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: c.Namespace, Labels: selectorLabels(c)},
		Status:     corev1.PodStatus{PodIP: ip, Phase: corev1.PodRunning},
	}
}

func authSecret(t *testing.T, r *KividbClusterReconciler, c *kividbv1alpha1.KividbCluster) *corev1.Secret {
	t.Helper()
	var s corev1.Secret
	if err := r.Get(context.Background(), client.ObjectKey{Namespace: c.Namespace, Name: secretName(c)}, &s); err != nil {
		t.Fatal(err)
	}
	return &s
}

// Two clusters, the same name in two namespaces: each auth Secret holds
// its own cluster's token, and none holds the operator's key.
func TestEachClusterGetsItsOwnToken(t *testing.T) {
	a := tokenCluster("team-a", "cache", "uid-a")
	b := tokenCluster("team-b", "cache", "uid-b")
	r := shardedReconciler(t, a, b)
	ctx := context.Background()
	for _, c := range []*kividbv1alpha1.KividbCluster{a, b} {
		if _, _, err := r.reconcileSecret(ctx, c, nil, nil, "user default on nopass ~* &* +@all", ""); err != nil {
			t.Fatal(err)
		}
	}
	ta := secretString(authSecret(t, r, a), agentapi.TokenSecretKey)
	tb := secretString(authSecret(t, r, b), agentapi.TokenSecretKey)
	if ta == "" || tb == "" || ta == tb {
		t.Fatalf("tokens %q and %q", ta, tb)
	}
	if ta != agentapi.ClusterToken(testTokenKey, "team-a", "cache", "uid-a") || ta != r.Agent.ClusterToken(a) {
		t.Fatalf("team-a's token is not its derived one")
	}
	for _, c := range []*kividbv1alpha1.KividbCluster{a, b} {
		s := authSecret(t, r, c)
		for k, v := range s.StringData {
			if k == agentapi.TokenKeySecretKey || v == testTokenKey {
				t.Errorf("%s/%s holds the operator's key under %s", c.Namespace, s.Name, k)
			}
		}
		for k, v := range s.Data {
			if k == agentapi.TokenKeySecretKey || string(v) == testTokenKey {
				t.Errorf("%s/%s holds the operator's key under %s", c.Namespace, s.Name, k)
			}
		}
		if secretString(s, agentapi.PreviousTokenSecretKey) != "" {
			t.Errorf("a new cluster has a previous token")
		}
	}

	// Each cluster's agents are sent only that cluster's token: B's agent,
	// which takes B's, refuses what is sent to A's.
	agents := newTokenAgents()
	agents.set(tb, "10.0.2.1")
	r.Agent.http.Transport = agents
	if _, err := r.agentFor(a).Status(ctx, "10.0.2.1"); err == nil || !strings.Contains(err.Error(), "401") {
		t.Fatalf("B's agent took A's client: %v", err)
	}
	if _, err := r.agentFor(b).Status(ctx, "10.0.2.1"); err != nil {
		t.Fatal(err)
	}
	for _, sent := range agents.sent["10.0.2.1"] {
		if sent == testTokenKey {
			t.Fatal("the key itself was sent")
		}
	}

	// Made again under the same name: a new UID, a new token.
	again := tokenCluster("team-a", "cache", "uid-a2")
	if r.Agent.ClusterToken(again) == ta {
		t.Fatal("a cluster made again under its name kept the token")
	}
}

// An upgrade from before 0.7.2: the cluster's auth Secret, and its running
// agents, hold the token every cluster shared. The operator writes the
// cluster's own and keeps reaching the agents with the shared one until
// their mounts have the new token; then the shared one is no longer sent,
// and the agents no longer take it.
func TestUpgradeFromTheSharedToken(t *testing.T) {
	const shared = "5ba7ed"
	c := tokenCluster("team-a", "cache", "uid-a")
	old := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: secretName(c), Namespace: c.Namespace,
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(c, kividbv1alpha1.GroupVersion.WithKind("KividbCluster"))}},
		Data: map[string][]byte{AclFileName: []byte("user default on nopass"), agentapi.TokenSecretKey: []byte(shared)},
	}
	pods := []corev1.Pod{tokenPod(c, "cache-0", "10.0.0.1"), tokenPod(c, "cache-1", "10.0.0.2")}
	r := shardedReconciler(t, c, old)
	events := record.NewFakeRecorder(10)
	r.Recorder = events
	now := time.Date(2026, 11, 21, 10, 0, 0, 0, time.UTC)
	r.clock = func() time.Time { return now }
	agents := newTokenAgents()
	agents.set(shared, "10.0.0.1", "10.0.0.2")
	r.Agent.http.Transport = agents
	ctx := context.Background()

	if _, _, err := r.reconcileSecret(ctx, c, nil, nil, "user default on nopass", ""); err != nil {
		t.Fatal(err)
	}
	own := r.Agent.ClusterToken(c)
	s := authSecret(t, r, c)
	if secretString(s, agentapi.TokenSecretKey) != own || secretString(s, agentapi.PreviousTokenSecretKey) != shared || s.Annotations[AgentTokenChangedAnnotation] == "" {
		t.Fatalf("auth Secret after the upgrade: %v %v", s.StringData, s.Annotations)
	}

	// The agents still take only the shared token: reached anyway.
	if _, err := r.agentFor(c).Status(ctx, "10.0.0.1"); err != nil {
		t.Fatalf("agent still on the shared token not reached: %v", err)
	}
	if got := agents.sent["10.0.0.1"]; len(got) != 2 || got[0] != own || got[1] != shared {
		t.Fatalf("sent %q: want the own token first, the shared one after the 401", got)
	}
	r.reconcileAgentToken(ctx, c, pods)
	cond := findCondition(c.Status.Conditions, AgentTokenCondition)
	if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != AgentTokenRolling || !strings.Contains(cond.Message, "cache-0, cache-1") {
		t.Fatalf("condition while rolling: %+v", cond)
	}

	// The kubelet updates one pod's mount, then the other's.
	agents.set(own, "10.0.0.1")
	r.reconcileAgentToken(ctx, c, pods)
	cond = findCondition(c.Status.Conditions, AgentTokenCondition)
	if cond.Status != metav1.ConditionFalse || strings.Contains(cond.Message, "cache-0,") || !strings.Contains(cond.Message, "cache-1") {
		t.Fatalf("condition with one pod left: %+v", cond)
	}
	agents.set(own, "10.0.0.2")
	r.reconcileAgentToken(ctx, c, pods)
	cond = findCondition(c.Status.Conditions, AgentTokenCondition)
	if cond.Status != metav1.ConditionTrue || cond.Reason != AgentTokenOwn {
		t.Fatalf("condition once rolled: %+v", cond)
	}
	s = authSecret(t, r, c)
	if secretString(s, agentapi.PreviousTokenSecretKey) != "" || s.Annotations[AgentTokenChangedAnnotation] != "" {
		t.Fatalf("the previous token is still kept: %v %v", s.StringData, s.Annotations)
	}
	if ev := <-events.Events; !strings.Contains(ev, "AgentTokenRolled") {
		t.Fatalf("event %q", ev)
	}

	// An agent that took the shared token again (it would only if its
	// Secret did) is no longer sent it.
	agents.set(shared, "10.0.0.1")
	agents.sent = map[string][]string{}
	if _, err := r.agentFor(c).Status(ctx, "10.0.0.1"); err == nil {
		t.Fatal("the shared token is still sent")
	}
	for _, sent := range agents.sent["10.0.0.1"] {
		if sent == shared {
			t.Fatal("the shared token is still sent")
		}
	}
}

// The previous token is sent for agentTokenFallbackWindow at most: an
// agent that never takes the new one stops being reached with it.
func TestAgentTokenFallbackEnds(t *testing.T) {
	const shared = "5ba7ed"
	c := tokenCluster("team-a", "cache", "uid-a")
	old := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: secretName(c), Namespace: c.Namespace,
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(c, kividbv1alpha1.GroupVersion.WithKind("KividbCluster"))}},
		Data: map[string][]byte{agentapi.TokenSecretKey: []byte(shared)},
	}
	pods := []corev1.Pod{tokenPod(c, "cache-0", "10.0.0.1")}
	r := shardedReconciler(t, c, old)
	events := record.NewFakeRecorder(10)
	r.Recorder = events
	now := time.Date(2026, 11, 21, 10, 0, 0, 0, time.UTC)
	r.clock = func() time.Time { return now }
	agents := newTokenAgents()
	agents.set(shared, "10.0.0.1")
	r.Agent.http.Transport = agents
	ctx := context.Background()
	if _, _, err := r.reconcileSecret(ctx, c, nil, nil, "user default on nopass", ""); err != nil {
		t.Fatal(err)
	}

	now = now.Add(agentTokenFallbackWindow - time.Minute)
	if _, err := r.agentFor(c).Status(ctx, "10.0.0.1"); err != nil {
		t.Fatalf("within the window: %v", err)
	}
	now = now.Add(2 * time.Minute)
	if _, err := r.agentFor(c).Status(ctx, "10.0.0.1"); err == nil {
		t.Fatal("the previous token is sent after the window")
	}
	r.reconcileAgentToken(ctx, c, pods)
	if s := authSecret(t, r, c); secretString(s, agentapi.PreviousTokenSecretKey) != "" {
		t.Fatal("the previous token is kept after the window")
	}
	cond := findCondition(c.Status.Conditions, AgentTokenCondition)
	if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != AgentTokenRefused || !strings.Contains(cond.Message, "cache-0") {
		t.Fatalf("condition: %+v", cond)
	}
	if ev := <-events.Events; !strings.Contains(ev, "AgentTokenFallbackEnded") || strings.Contains(ev, shared) {
		t.Fatalf("event %q", ev)
	}

	// Once that agent takes it (restarted, say), the condition says so.
	agents.set(r.Agent.ClusterToken(c), "10.0.0.1")
	r.reconcileAgentToken(ctx, c, pods)
	if cond := findCondition(c.Status.Conditions, AgentTokenCondition); cond.Status != metav1.ConditionTrue {
		t.Fatalf("condition: %+v", cond)
	}
}

// A sharded cluster's shards share its auth Secret: every shard's pods
// are asked, and the condition names the ones left.
func TestShardedClusterAgentTokenRoll(t *testing.T) {
	const shared = "5ba7ed"
	c := shardedCluster("s", 3, 1)
	c.UID = "uid-s"
	old := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: secretName(c), Namespace: c.Namespace,
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(c, kividbv1alpha1.GroupVersion.WithKind("KividbCluster"))}},
		Data: map[string][]byte{agentapi.TokenSecretKey: []byte(shared)},
	}
	var pods []corev1.Pod
	agents := newTokenAgents()
	for s := int32(0); s < 3; s++ {
		for n := int32(0); n < 2; n++ {
			ip := fmt.Sprintf("10.0.%d.%d", s, n+1)
			pods = append(pods, *shardedPod(c, s, n, ip))
			agents.set(shared, ip)
		}
	}
	r := shardedReconciler(t, c, old)
	r.Agent.http.Transport = agents
	ctx := context.Background()
	if _, _, err := r.reconcileSecret(ctx, c, nil, nil, "user default on nopass", ""); err != nil {
		t.Fatal(err)
	}
	own := r.Agent.ClusterToken(c)
	for i := range pods {
		if i != 3 {
			agents.set(own, pods[i].Status.PodIP)
		}
	}
	r.reconcileAgentToken(ctx, c, pods)
	cond := findCondition(c.Status.Conditions, AgentTokenCondition)
	if cond == nil || cond.Reason != AgentTokenRolling || !strings.Contains(cond.Message, "previous token: "+pods[3].Name+";") {
		t.Fatalf("condition: %+v", cond)
	}
	// The pod left is still reached, through the fallback, by its shard's
	// cluster calls.
	if _, err := r.agentFor(c).ClusterStatus(ctx, pods[3].Status.PodIP); err != nil && strings.Contains(err.Error(), "401") {
		t.Fatalf("the pod left is not reached: %v", err)
	}
	agents.set(own, pods[3].Status.PodIP)
	r.reconcileAgentToken(ctx, c, pods)
	if cond := findCondition(c.Status.Conditions, AgentTokenCondition); cond.Status != metav1.ConditionTrue {
		t.Fatalf("condition: %+v", cond)
	}
}

// The backup Job takes the cluster's token, and its previous one, from the
// auth Secret: never as a literal in its spec, which `kubectl describe`
// would show.
func TestBackupJobTakesTheTokensFromTheSecret(t *testing.T) {
	c := tokenCluster("team-a", "cache", "uid-a")
	snap := &kividbv1alpha1.KividbSnapshotConfig{ObjectMeta: metav1.ObjectMeta{Name: "hourly"}, Spec: kividbv1alpha1.KividbSnapshotConfigSpec{Schedule: "0 * * * *"}}
	cj := desiredBackupCronJob(c, snap)
	env := cj.Spec.JobTemplate.Spec.Template.Spec.Containers[0].Env
	want := map[string]string{agentapi.TokenEnv: agentapi.TokenSecretKey, agentapi.PreviousTokenEnv: agentapi.PreviousTokenSecretKey}
	for _, e := range env {
		key, ok := want[e.Name]
		if !ok {
			continue
		}
		delete(want, e.Name)
		if e.Value != "" || e.ValueFrom == nil || e.ValueFrom.SecretKeyRef == nil || e.ValueFrom.SecretKeyRef.Name != secretName(c) || e.ValueFrom.SecretKeyRef.Key != key {
			t.Errorf("%s: %+v", e.Name, e)
		}
	}
	if len(want) != 0 {
		t.Fatalf("missing %v in %+v", want, env)
	}
	// The agents take theirs the same way.
	for _, e := range agentEnv(c, nil, nil) {
		if strings.Contains(e.Name, "TOKEN") && e.Value != "" {
			t.Errorf("agent env %s is a literal", e.Name)
		}
	}
}

// A change time pushed into the future (by whoever can write the auth
// Secret) does not extend the fallback: the operator writes now in its
// place, and the window ends agentTokenFallbackWindow after that.
func TestAgentTokenChangeTimeInTheFuture(t *testing.T) {
	const shared = "5ba7ed"
	c := tokenCluster("team-a", "cache", "uid-a")
	old := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: secretName(c), Namespace: c.Namespace,
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(c, kividbv1alpha1.GroupVersion.WithKind("KividbCluster"))}},
		Data: map[string][]byte{agentapi.TokenSecretKey: []byte(shared)},
	}
	pods := []corev1.Pod{tokenPod(c, "cache-0", "10.0.0.1")}
	r := shardedReconciler(t, c, old)
	now := time.Date(2026, 11, 21, 10, 0, 0, 0, time.UTC)
	r.clock = func() time.Time { return now }
	agents := newTokenAgents()
	agents.set(shared, "10.0.0.1")
	r.Agent.http.Transport = agents
	ctx := context.Background()
	if _, _, err := r.reconcileSecret(ctx, c, nil, nil, "user default on nopass", ""); err != nil {
		t.Fatal(err)
	}

	s := authSecret(t, r, c)
	s.Annotations[AgentTokenChangedAnnotation] = now.Add(365 * 24 * time.Hour).Format(time.RFC3339)
	if err := r.Update(ctx, s); err != nil {
		t.Fatal(err)
	}
	r.reconcileAgentToken(ctx, c, pods)
	if got := authSecret(t, r, c).Annotations[AgentTokenChangedAnnotation]; got != now.Format(time.RFC3339) {
		t.Fatalf("change time %q, want now", got)
	}
	now = now.Add(agentTokenFallbackWindow - time.Minute)
	if _, err := r.agentFor(c).Status(ctx, "10.0.0.1"); err != nil {
		t.Fatalf("within the window: %v", err)
	}
	now = now.Add(2 * time.Minute)
	if _, err := r.agentFor(c).Status(ctx, "10.0.0.1"); err == nil {
		t.Fatal("the previous token is still sent after the window")
	}

	// Even before the operator corrects it, a future time counts as now.
	s = authSecret(t, r, c)
	s.Annotations = map[string]string{AgentTokenChangedAnnotation: now.Add(time.Hour).Format(time.RFC3339)}
	if r.agentFallbackExpired(s) {
		t.Fatal("a future change time counted as expired")
	}
	now = now.Add(agentTokenFallbackWindow + time.Minute)
	s.Annotations[AgentTokenChangedAnnotation] = now.Add(-agentTokenFallbackWindow - time.Second).Format(time.RFC3339)
	if !r.agentFallbackExpired(s) {
		t.Fatal("an old change time did not expire")
	}
}

// The auth Secret still holds a token other than the cluster's own (not
// yet rewritten, or the cache not yet showing the rewrite): that token,
// the cluster's own Secret's, is sent after a 401, and only it.
func TestAgentTokenFromAStaleSecret(t *testing.T) {
	const held = "5ba7ed"
	c := tokenCluster("team-a", "cache", "uid-a")
	other := tokenCluster("team-b", "cache", "uid-b")
	stale := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: secretName(c), Namespace: c.Namespace,
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(c, kividbv1alpha1.GroupVersion.WithKind("KividbCluster"))}},
		Data: map[string][]byte{agentapi.TokenSecretKey: []byte(held)},
	}
	// Not the cluster's: never used.
	foreign := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: secretName(other), Namespace: other.Namespace},
		Data:       map[string][]byte{agentapi.TokenSecretKey: []byte("f0e1gn")},
	}
	r := shardedReconciler(t, c, stale, foreign)
	agents := newTokenAgents()
	agents.set(held, "10.0.0.1")
	r.Agent.http.Transport = agents
	ctx := context.Background()

	own := r.Agent.ClusterToken(c)
	if got := r.previousAgentTokens(c, own); len(got) != 1 || got[0] != held {
		t.Fatalf("previous tokens %q, want the Secret's", got)
	}
	if _, err := r.agentFor(c).Status(ctx, "10.0.0.1"); err != nil {
		t.Fatalf("agent on the Secret's token not reached: %v", err)
	}
	if got := agents.sent["10.0.0.1"]; len(got) != 2 || got[0] != own || got[1] != held {
		t.Fatalf("sent %q", got)
	}
	// The Secret holds the own token: nothing else is sent.
	if got := r.previousAgentTokens(c, held); len(got) != 0 {
		t.Fatalf("previous tokens when the Secret is current: %q", got)
	}
	// A Secret the cluster does not control gives nothing.
	if got := r.previousAgentTokens(other, r.Agent.ClusterToken(other)); len(got) != 0 {
		t.Fatalf("tokens from a Secret the cluster does not control: %q", got)
	}
}

// hangingAgents never answer until the request is given up.
type hangingAgents struct{}

func (hangingAgents) RoundTrip(req *http.Request) (*http.Response, error) {
	<-req.Context().Done()
	return nil, req.Context().Err()
}

// The agents are asked at once, within one agent timeout overall: the
// pods of a node that is gone cost one timeout, not one each.
func TestAgentTokenProbeIsParallel(t *testing.T) {
	c := tokenCluster("team-a", "cache", "uid-a")
	var pods []corev1.Pod
	for i := 0; i < 8; i++ {
		pods = append(pods, tokenPod(c, fmt.Sprintf("cache-%d", i), fmt.Sprintf("10.0.0.%d", i+1)))
	}
	pods = append(pods, tokenPod(c, "cache-pending", ""))
	a := NewAgentClient(300*time.Millisecond, testTokenKey)
	a.http.Transport = hangingAgents{}
	start := time.Now()
	refusing, unreachable := probeAgentToken(context.Background(), a.WithTokens("t"), pods)
	if took := time.Since(start); took > 2*time.Second {
		t.Fatalf("took %s for 8 silent agents with a 300ms timeout", took)
	}
	if len(refusing) != 0 || len(unreachable) != 8 || unreachable[0] != "cache-0" || unreachable[7] != "cache-7" {
		t.Fatalf("refusing %v, unreachable %v", refusing, unreachable)
	}
}
