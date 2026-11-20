package main

import (
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	kividbv1alpha1 "github.com/kividbio/kividb-operator/api/v1alpha1"
	"github.com/kividbio/kividb-operator/internal/agentapi"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// defaultAgentTokenDir is where the chart mounts the operator's agent
// token Secret. The GUI reads it as files, never through the Kubernetes
// API: its RBAC has no access to Secrets.
const defaultAgentTokenDir = "/etc/kividb-agent-token"

// agentTokenRefresh is how often the files are read again: the operator
// creates the Secret at its first start, possibly after the GUI's, and the
// kubelet then fills in the (optional) mount; and an admin may change the
// key.
const agentTokenRefresh = 30 * time.Second

// agentTokenCondition is the operator's AgentTokenCurrent condition
// (internal/controller.AgentTokenCondition): True once every agent of the
// cluster takes the cluster's own token.
const agentTokenCondition = "AgentTokenCurrent"

type cachedFile struct {
	value string
	read  time.Time
}

var agentTokenCache struct {
	sync.Mutex
	files map[string]cachedFile
}

// readAgentTokenFile is the trimmed content of the file the environment
// variable envFile names, else of name in defaultAgentTokenDir, read at
// most every agentTokenRefresh.
func readAgentTokenFile(envFile, name string) string {
	path := os.Getenv(envFile)
	if path == "" {
		path = filepath.Join(defaultAgentTokenDir, name)
	}
	agentTokenCache.Lock()
	defer agentTokenCache.Unlock()
	if f, ok := agentTokenCache.files[path]; ok && f.value != "" && time.Since(f.read) < agentTokenRefresh {
		return f.value
	}
	if agentTokenCache.files == nil {
		agentTokenCache.files = map[string]cachedFile{}
	}
	if b, err := os.ReadFile(path); err == nil {
		agentTokenCache.files[path] = cachedFile{value: strings.TrimSpace(string(b)), read: time.Now()}
	} else if os.IsNotExist(err) {
		// Gone from the Secret (the key was removed): not kept.
		delete(agentTokenCache.files, path)
	}
	return agentTokenCache.files[path].value
}

// agentTokenKey is the operator's agent token key: AGENT_TOKEN_KEY if
// set, else the contents of AGENT_TOKEN_KEY_FILE (default token-key in
// defaultAgentTokenDir).
func agentTokenKey() string {
	if k := os.Getenv("AGENT_TOKEN_KEY"); k != "" {
		return k
	}
	return readAgentTokenFile("AGENT_TOKEN_KEY_FILE", agentapi.TokenKeySecretKey)
}

// agentTokenRolling is the AgentTokenCurrent reason while the operator
// still sends a cluster's agents their previous token after a 401
// (internal/controller.AgentTokenRolling).
const agentTokenRolling = "Rolling"

// agentTokenFallbackWindow is how long after AgentTokenCurrent turned
// False the GUI still sends the operator's agent-token value after a 401:
// the operator's own bound on its fallback
// (internal/controller.agentTokenFallbackWindow).
const agentTokenFallbackWindow = 30 * time.Minute

// guiNow is the clock of the fallback window; tests replace it.
var guiNow = time.Now

// legacyAgentToken is the operator's agent-token value: AGENT_TOKEN if
// set, else the contents of AGENT_TOKEN_FILE (default agent-token in
// defaultAgentTokenDir). Clusters created by operator 0.7.0 or 0.7.1 hold
// it until the operator writes their own token.
func legacyAgentToken() string {
	if t := os.Getenv(agentapi.TokenEnv); t != "" {
		return t
	}
	return readAgentTokenFile("AGENT_TOKEN_FILE", agentapi.TokenSecretKey)
}

// agentTokens are the tokens the GUI sends to c's agents, in order (see
// agentapi.TokenTransport): c's own token, derived from the operator's
// key as the operator derives it; and, on a 401 only, the operator's
// agent-token value, but only while c's AgentTokenCurrent condition has
// reason Rolling and became False at most agentTokenFallbackWindow ago.
// With no key mounted (an operator 0.7.0 or 0.7.1), the agent-token
// value alone.
func agentTokens(c *kividbv1alpha1.KividbCluster) []string {
	key := agentTokenKey()
	if key == "" {
		return []string{legacyAgentToken()}
	}
	tokens := []string{agentapi.ClusterToken(key, c.Namespace, c.Name, string(c.UID))}
	if legacyFallbackOpen(c) {
		if legacy := legacyAgentToken(); legacy != "" {
			tokens = append(tokens, legacy)
		}
	}
	return tokens
}

// legacyFallbackOpen: the operator reports c's agents moving to their own
// token (reason Rolling), and for no longer than agentTokenFallbackWindow.
// Any other reason, or no condition at all, closes it. A transition time
// up to clockSkew later than now counts as now (the operator's clock may
// be a little ahead of the GUI's); one further out closes it, since the
// GUI, which cannot correct it, would otherwise keep the window open.
func legacyFallbackOpen(c *kividbv1alpha1.KividbCluster) bool {
	cond := meta.FindStatusCondition(c.Status.Conditions, agentTokenCondition)
	if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != agentTokenRolling {
		return false
	}
	now := guiNow()
	since := cond.LastTransitionTime.Time
	if since.After(now.Add(clockSkew)) {
		return false
	}
	if since.After(now) {
		since = now
	}
	return now.Sub(since) <= agentTokenFallbackWindow
}

// clockSkew is how far ahead of the GUI's clock the operator's may be.
const clockSkew = time.Minute
