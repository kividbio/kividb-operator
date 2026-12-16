package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/kividbio/kividb-operator/internal/agentapi"
)

// mountedAgent is an agent whose mounted auth Secret holds token, as the
// operator writes it for one cluster.
func mountedAgent(t *testing.T, token string) (h http.Handler, tokenFile string) {
	t.Helper()
	dir := t.TempDir()
	tokenFile = filepath.Join(dir, agentapi.TokenSecretKey)
	if err := os.WriteFile(tokenFile, []byte(token), 0o600); err != nil {
		t.Fatal(err)
	}
	return (&server{cfg: agentConfig{
		AgentToken: token,
		AclFile:    filepath.Join(dir, "users.acl"),
		KividbAddr: "127.0.0.1:1",
	}}).routes(), tokenFile
}

func statusWith(h http.Handler, token string) int {
	req := httptest.NewRequest(http.MethodGet, "/status", nil)
	agentapi.SetToken(req, token)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec.Code
}

// Whoever holds cluster A's token (it is in A's namespace) cannot drive
// cluster B's agents.
func TestOneClustersTokenIsRefusedByAnother(t *testing.T) {
	const key = "operator-key"
	tokenA := agentapi.ClusterToken(key, "team-a", "cache", "uid-a")
	tokenB := agentapi.ClusterToken(key, "team-b", "cache", "uid-b")
	agentB, _ := mountedAgent(t, tokenB)
	for _, path := range []string{"/status", "/exec", "/promote", "/cluster/failover"} {
		method := http.MethodPost
		if path == "/status" {
			method = http.MethodGet
		}
		req := httptest.NewRequest(method, path, strings.NewReader(`{"args":["FLUSHALL"]}`))
		agentapi.SetToken(req, tokenA)
		rec := httptest.NewRecorder()
		agentB.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Errorf("%s with cluster A's token: %d, want 401", path, rec.Code)
		}
		if strings.Contains(rec.Body.String(), tokenA) || strings.Contains(rec.Body.String(), tokenB) {
			t.Errorf("%s: the answer shows a token: %s", path, rec.Body.String())
		}
	}
	if code := statusWith(agentB, tokenB); code == http.StatusUnauthorized {
		t.Fatalf("cluster B's own token: %d", code)
	}
	// Nor with the key itself.
	if code := statusWith(agentB, key); code != http.StatusUnauthorized {
		t.Fatalf("the operator's key: %d, want 401", code)
	}
}

// After an upgrade, an agent takes the shared token until the kubelet
// writes the cluster's own into its mount, and from then on only that.
func TestAgentMovesFromTheSharedToken(t *testing.T) {
	const shared = "5ba7ed"
	own := agentapi.ClusterToken("operator-key", "team-a", "cache", "uid-a")
	agent, tokenFile := mountedAgent(t, shared)
	srv := httptest.NewServer(agent)
	defer srv.Close()
	client := &http.Client{Transport: &agentapi.TokenTransport{Tokens: []string{own, shared}}}
	get := func() int {
		resp, err := client.Get(srv.URL + "/status")
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}
	if code := get(); code == http.StatusUnauthorized {
		t.Fatalf("still on the shared token, not reached: %d", code)
	}
	if err := os.WriteFile(tokenFile, []byte(own+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if code := get(); code == http.StatusUnauthorized {
		t.Fatalf("on its own token, not reached: %d", code)
	}
	if code := statusWith(agent, shared); code != http.StatusUnauthorized {
		t.Fatalf("the shared token after the mount changed: %d, want 401", code)
	}
}

// The backup Job, started while the cluster's agents are still on the
// token their Secret held before, reaches them with AGENT_TOKEN_PREVIOUS.
func TestBackupTriggerFallsBackToThePreviousToken(t *testing.T) {
	agent := fakeAgent(t, agentapi.RoleMaster, "previous")
	defer agent.Close()
	host := strings.TrimPrefix(agent.URL, "http://")
	t.Cleanup(func() { agentTransport = nil })

	agentTransport = &agentapi.TokenTransport{Tokens: []string{"current"}}
	if _, err := findAgent(context.Background(), []string{host}, agentapi.RoleMaster, "current"); err == nil {
		t.Fatal("found the agent without the previous token")
	}
	agentTransport = &agentapi.TokenTransport{Tokens: []string{"current", "previous"}}
	if got, err := findAgent(context.Background(), []string{host}, agentapi.RoleMaster, "current"); err != nil || got != host {
		t.Fatalf("with the previous token: %q, %v", got, err)
	}
}
