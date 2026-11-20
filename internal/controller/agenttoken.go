package controller

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"

	"github.com/kividbio/kividb-operator/internal/agentapi"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// DefaultAgentTokenSecret is the Secret, in the operator's namespace, that
// holds the agent token key when --agent-token-secret does not name
// another.
const DefaultAgentTokenSecret = "kividb-operator-agent-token"

// EnsureAgentTokenKey returns the key kept in the Secret namespace/name
// (agentapi.TokenKeySecretKey), from which each cluster's agent token is
// derived (agentapi.ClusterToken). It creates the Secret, or adds the key
// to one that has none, with 32 random bytes. The key stays in that
// Secret: what reaches a cluster's namespace is only that cluster's token.
//
// A Secret made by operator 0.7.0 or 0.7.1 holds only an agent-token
// value (agentapi.TokenSecretKey), which those versions also wrote into
// each cluster's auth Secret. It gets a new random key, not one made from
// that value: the value is in those clusters' namespaces, and a key made
// from it could be worked out there. The value is left where it is, for
// the GUI to reach agents still on it while they move to their own.
//
// It is called once at startup, before the manager's cache runs, so c must
// be a direct (uncached) client.
func EnsureAgentTokenKey(ctx context.Context, c client.Client, namespace, name string) (string, error) {
	for attempt := 0; ; attempt++ {
		key, err := ensureAgentTokenKey(ctx, c, namespace, name)
		// Another replica of the operator wrote it first: read theirs.
		if (apierrors.IsConflict(err) || apierrors.IsAlreadyExists(err)) && attempt < 3 {
			continue
		}
		if err != nil {
			return "", fmt.Errorf("agent token Secret %s/%s: %w", namespace, name, err)
		}
		return key, nil
	}
}

func ensureAgentTokenKey(ctx context.Context, c client.Client, namespace, name string) (string, error) {
	var s corev1.Secret
	err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, &s)
	if err != nil && !apierrors.IsNotFound(err) {
		return "", err
	}
	if err == nil {
		if key := string(s.Data[agentapi.TokenKeySecretKey]); key != "" {
			return key, nil
		}
	}
	key, genErr := randomHex(32)
	if genErr != nil {
		return "", fmt.Errorf("generating the agent token key: %w", genErr)
	}
	if apierrors.IsNotFound(err) {
		s = corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: namespace,
				Labels:    map[string]string{"app.kubernetes.io/managed-by": managedByValue},
			},
			Type: corev1.SecretTypeOpaque,
			Data: map[string][]byte{agentapi.TokenKeySecretKey: []byte(key)},
		}
		return key, c.Create(ctx, &s)
	}
	if s.Data == nil {
		s.Data = map[string][]byte{}
	}
	s.Data[agentapi.TokenKeySecretKey] = []byte(key)
	// An update, not a patch: it fails on a conflict, so two replicas
	// starting together cannot each keep a key of their own.
	return key, c.Update(ctx, &s)
}

func randomHex(n int) (string, error) {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}
