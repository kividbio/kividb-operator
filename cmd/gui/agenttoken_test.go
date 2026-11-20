package main

import (
	"os"
	"path/filepath"
	"testing"

	kividbv1alpha1 "github.com/kividbio/kividb-operator/api/v1alpha1"
	"github.com/kividbio/kividb-operator/internal/agentapi"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// tokenFiles stands in for the mounted operator Secret: key and the shared
// token from before 0.7.2, either of them "" for none.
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

	// Upgraded from 0.7.1: the shared token is sent on a 401 only while
	// the operator has not seen all of the cluster's agents take their own.
	tokenFiles(t, "key", "5ba7ed")
	if got := agentTokens(a); len(got) != 2 || got[0] != ta[0] || got[1] != "5ba7ed" {
		t.Fatalf("while rolling: %q", got)
	}
	a.Status.Conditions = []metav1.Condition{{Type: agentTokenCondition, Status: metav1.ConditionTrue}}
	if got := agentTokens(a); len(got) != 1 || got[0] != ta[0] {
		t.Fatalf("once rolled: %q", got)
	}

	// An operator before 0.7.2 (no key yet): the shared token.
	tokenFiles(t, "", "5ba7ed")
	if got := agentTokens(b); len(got) != 1 || got[0] != "5ba7ed" {
		t.Fatalf("no key: %q", got)
	}
}
