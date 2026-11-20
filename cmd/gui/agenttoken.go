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

// legacyAgentToken is the token every cluster's agents shared before
// operator 0.7.2: AGENT_TOKEN if set, else the contents of
// AGENT_TOKEN_FILE (default agent-token in defaultAgentTokenDir).
func legacyAgentToken() string {
	if t := os.Getenv(agentapi.TokenEnv); t != "" {
		return t
	}
	return readAgentTokenFile("AGENT_TOKEN_FILE", agentapi.TokenSecretKey)
}

// agentTokens are the tokens the GUI sends to c's agents, in order (see
// agentapi.TokenTransport): c's own token, derived from the operator's
// key as the operator derives it; and, on a 401 only, the token shared
// before 0.7.2, but only while the operator has not yet seen all of c's
// agents take their own (or there is no key yet: an operator before
// 0.7.2).
func agentTokens(c *kividbv1alpha1.KividbCluster) []string {
	key := agentTokenKey()
	if key == "" {
		return []string{legacyAgentToken()}
	}
	tokens := []string{agentapi.ClusterToken(key, c.Namespace, c.Name, string(c.UID))}
	if !meta.IsStatusConditionPresentAndEqual(c.Status.Conditions, agentTokenCondition, metav1.ConditionTrue) {
		if legacy := legacyAgentToken(); legacy != "" {
			tokens = append(tokens, legacy)
		}
	}
	return tokens
}
