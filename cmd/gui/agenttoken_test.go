package main

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	kividbv1alpha1 "github.com/kividbio/kividb-operator/api/v1alpha1"
	"github.com/kividbio/kividb-operator/internal/agentapi"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// tokenFiles stands in for the mounted operator Secret: key and the
// operator's agent-token value, either of them "" for none.
func tokenFiles(t *testing.T, key, shared string) {
	t.Helper()
	dir := t.TempDir()
	write := func(env, name, v string) {
		p := filepath.Join(dir, name)
		if v != "" {
			if err := os.WriteFile(p, []byte(v+"\n"), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		t.Setenv(env, p)
	}
	write("AGENT_TOKEN_KEY_FILE", agentapi.TokenKeySecretKey, key)
	write("AGENT_TOKEN_FILE", agentapi.TokenSecretKey, shared)
	t.Setenv("AGENT_TOKEN_KEY", "")
	t.Setenv(agentapi.TokenEnv, "")
	agentTokenCache.Lock()
	agentTokenCache.files = nil
	agentTokenCache.Unlock()
}

// fixedClock sets the GUI's clock to *now for the test.
func fixedClock(t *testing.T, now *time.Time) {
	t.Helper()
	guiNow = func() time.Time { return *now }
	t.Cleanup(func() { guiNow = time.Now })
}

func TestGUISendsEachClusterItsOwnToken(t *testing.T) {
	a := &kividbv1alpha1.KividbCluster{ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: "cache", UID: types.UID("uid-a")}}
	b := &kividbv1alpha1.KividbCluster{ObjectMeta: metav1.ObjectMeta{Namespace: "team-b", Name: "cache", UID: types.UID("uid-b")}}

	tokenFiles(t, "key", "")
	ta, tb := agentTokens(a), agentTokens(b)
	if len(ta) != 1 || ta[0] != agentapi.ClusterToken("key", "team-a", "cache", "uid-a") {
		t.Fatalf("cluster A: %q", ta)
	}
	if len(tb) != 1 || tb[0] == ta[0] {
		t.Fatalf("cluster B: %q", tb)
	}

	// The operator's agent-token value is sent on a 401 only while the
	// operator reports the cluster Rolling, within the window.
	tokenFiles(t, "key", "5ba7ed")
	now := time.Date(2026, 11, 21, 10, 0, 0, 0, time.UTC)
	fixedClock(t, &now)
	a.Status.Conditions = []metav1.Condition{{Type: agentTokenCondition, Status: metav1.ConditionFalse, Reason: agentTokenRolling, LastTransitionTime: metav1.NewTime(now)}}
	if got := agentTokens(a); len(got) != 2 || got[0] != ta[0] || got[1] != "5ba7ed" {
		t.Fatalf("while rolling: %q", got)
	}
	a.Status.Conditions = []metav1.Condition{{Type: agentTokenCondition, Status: metav1.ConditionTrue, Reason: "OwnToken", LastTransitionTime: metav1.NewTime(now)}}
	if got := agentTokens(a); len(got) != 1 || got[0] != ta[0] {
		t.Fatalf("once rolled: %q", got)
	}

	// No key mounted (an operator 0.7.0 or 0.7.1): the agent-token value.
	tokenFiles(t, "", "5ba7ed")
	if got := agentTokens(b); len(got) != 1 || got[0] != "5ba7ed" {
		t.Fatalf("no key: %q", got)
	}
}

// The fallback to the operator's agent-token value ends: after the window,
// for any reason but Rolling, and for a cluster with no condition.
func TestGUIFallbackEnds(t *testing.T) {
	c := &kividbv1alpha1.KividbCluster{ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: "cache", UID: types.UID("uid-a")}}
	tokenFiles(t, "key", "5ba7ed")
	start := time.Date(2026, 11, 21, 10, 0, 0, 0, time.UTC)
	now := start
	fixedClock(t, &now)
	cond := func(status metav1.ConditionStatus, reason string, at time.Time) {
		c.Status.Conditions = []metav1.Condition{{Type: agentTokenCondition, Status: status, Reason: reason, LastTransitionTime: metav1.NewTime(at)}}
	}
	fallsBack := func() bool { return len(agentTokens(c)) == 2 }

	cond(metav1.ConditionFalse, agentTokenRolling, start)
	now = start.Add(agentTokenFallbackWindow - time.Minute)
	if !fallsBack() {
		t.Fatal("no fallback within the window")
	}
	now = start.Add(agentTokenFallbackWindow + time.Minute)
	if fallsBack() {
		t.Fatal("fallback after the window")
	}

	// A transition time a little ahead (clock skew) counts as now; one
	// further in the future closes the fallback rather than extend it.
	now = start
	cond(metav1.ConditionFalse, agentTokenRolling, start.Add(30*time.Second))
	if !fallsBack() {
		t.Fatal("no fallback for a transition time within the clock skew")
	}
	cond(metav1.ConditionFalse, agentTokenRolling, start.Add(24*time.Hour))
	if fallsBack() {
		t.Fatal("fallback for a transition time far in the future")
	}

	for _, reason := range []string{"AgentsRefuseToken", "AgentsUnreachable", ""} {
		cond(metav1.ConditionFalse, reason, start)
		if fallsBack() {
			t.Fatalf("fallback with reason %q", reason)
		}
	}
	cond(metav1.ConditionTrue, "OwnToken", start)
	if fallsBack() {
		t.Fatal("fallback once rolled")
	}
	c.Status.Conditions = nil
	if fallsBack() {
		t.Fatal("fallback without a condition")
	}
}
