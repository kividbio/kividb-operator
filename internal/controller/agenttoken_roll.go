package controller

import (
	"context"
	"net/http"
	"strings"
	"time"

	kividbv1alpha1 "github.com/kividbio/kividb-operator/api/v1alpha1"
	"github.com/kividbio/kividb-operator/internal/agentapi"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
)

// AgentTokenCondition says whether every agent of a cluster takes the
// cluster's own token (True, reason AgentTokenOwn), or some may still be
// on the one its auth Secret held before (False): while the kubelet
// updates the mounted Secret after an upgrade from before 0.7.2, when
// every cluster shared one token, or after the operator's key was
// changed.
const AgentTokenCondition = "AgentTokenCurrent"

// The reasons of AgentTokenCondition.
const (
	AgentTokenOwn         = "OwnToken"
	AgentTokenRolling     = "Rolling"
	AgentTokenRefused     = "AgentsRefuseToken"
	AgentTokenUnreachable = "AgentsUnreachable"
)

// AgentTokenChangedAnnotation, on a cluster's auth Secret, is when its
// agent token last changed (RFC 3339): the previous one is tried for at
// most agentTokenFallbackWindow after that.
const AgentTokenChangedAnnotation = "kividb.io/agent-token-changed-at"

// agentTokenFallbackWindow bounds how long the previous token is sent to
// a cluster's agents that refuse the current one. The kubelet updates a
// mounted Secret within about a minute, and the agents read the token from
// it on every call; this leaves room for a slow sync, not for a cluster
// that never takes the new token.
const agentTokenFallbackWindow = 30 * time.Minute

// clusterAgentToken is c's agent token (empty without an AgentClient).
func (r *KividbClusterReconciler) clusterAgentToken(c *kividbv1alpha1.KividbCluster) string {
	if r.Agent == nil {
		return ""
	}
	return r.Agent.ClusterToken(c)
}

// agentFor is the client for c's agents: it sends c's own token and,
// on a 401 only, the token c's agents may still require (see
// previousAgentTokens). nil without an AgentClient.
func (r *KividbClusterReconciler) agentFor(c *kividbv1alpha1.KividbCluster) *AgentClient {
	if r.Agent == nil {
		return nil
	}
	current := r.Agent.ClusterToken(c)
	return r.Agent.WithTokens(append([]string{current}, r.previousAgentTokens(c, current)...)...)
}

// previousAgentTokens are the tokens c's agents may still require instead
// of current: what its auth Secret holds when that is not current (a
// Secret not yet rewritten, or the cache not yet showing it), and the
// Secret's previous token while agentTokenFallbackWindow lasts. They come
// only from c's own auth Secret, so they are never another cluster's.
func (r *KividbClusterReconciler) previousAgentTokens(c *kividbv1alpha1.KividbCluster, current string) []string {
	if r.Client == nil {
		return nil
	}
	var s corev1.Secret
	// From the cache: no API call per agent call.
	if err := r.Get(context.Background(), client.ObjectKey{Namespace: c.Namespace, Name: secretName(c)}, &s); err != nil {
		return nil
	}
	if !metav1.IsControlledBy(&s, c) {
		return nil
	}
	var out []string
	if t := secretString(&s, agentapi.TokenSecretKey); t != "" && t != current {
		out = append(out, t)
	}
	if t := secretString(&s, agentapi.PreviousTokenSecretKey); t != "" && t != current && !r.agentFallbackExpired(&s) {
		out = append(out, t)
	}
	return out
}

// agentFallbackExpired: agentTokenFallbackWindow has passed since s's
// token changed (or when is not recorded).
func (r *KividbClusterReconciler) agentFallbackExpired(s *corev1.Secret) bool {
	at, err := time.Parse(time.RFC3339, s.Annotations[AgentTokenChangedAnnotation])
	return err != nil || r.now().Sub(at) > agentTokenFallbackWindow
}

// notePreviousAgentToken keeps, on the auth Secret being written with
// token, the token it held until now, for the agents that still require
// it while the kubelet updates their mount.
func (r *KividbClusterReconciler) notePreviousAgentToken(secret *corev1.Secret, token string) {
	held := string(secret.Data[agentapi.TokenSecretKey])
	if held == "" || held == token {
		return
	}
	secret.StringData[agentapi.PreviousTokenSecretKey] = held
	if secret.Annotations == nil {
		secret.Annotations = map[string]string{}
	}
	secret.Annotations[AgentTokenChangedAnnotation] = r.now().UTC().Format(time.RFC3339)
}

// reconcileAgentToken follows c's agents onto c's own token after it
// changed: it asks each running pod's agent, with that token alone,
// whether it takes it. Once every one does, or agentTokenFallbackWindow
// has passed, the previous token is removed from the auth Secret, and with
// it the fallback. AgentTokenCondition says how far it is. Nothing is
// asked when nothing changed.
func (r *KividbClusterReconciler) reconcileAgentToken(ctx context.Context, c *kividbv1alpha1.KividbCluster, pods []corev1.Pod) {
	if r.Agent == nil {
		return
	}
	log := logf.FromContext(ctx)
	var s corev1.Secret
	if err := r.Get(ctx, client.ObjectKey{Namespace: c.Namespace, Name: secretName(c)}, &s); err != nil || !metav1.IsControlledBy(&s, c) {
		return
	}
	current := r.Agent.ClusterToken(c)
	previous := secretString(&s, agentapi.PreviousTokenSecretKey)
	cond := findCondition(c.Status.Conditions, AgentTokenCondition)
	if previous == "" && cond != nil && cond.Status == metav1.ConditionTrue {
		return
	}

	only := r.Agent.WithTokens(current)
	var refusing, unreachable []string
	for i := range pods {
		p := &pods[i]
		if p.Status.PodIP == "" || p.DeletionTimestamp != nil {
			// It reads the token when it starts: the mount is current.
			continue
		}
		code, err := only.statusCode(ctx, p.Status.PodIP)
		switch {
		case err == nil && code == http.StatusOK:
		case code == http.StatusUnauthorized:
			refusing = append(refusing, p.Name)
		default:
			unreachable = append(unreachable, p.Name)
		}
	}

	done := len(refusing) == 0 && len(unreachable) == 0
	if previous != "" && (done || r.agentFallbackExpired(&s)) {
		patch := client.MergeFrom(s.DeepCopy())
		delete(s.Data, agentapi.PreviousTokenSecretKey)
		delete(s.StringData, agentapi.PreviousTokenSecretKey)
		delete(s.Annotations, AgentTokenChangedAnnotation)
		if err := r.Patch(ctx, &s, patch); err != nil {
			log.Error(err, "removing the previous agent token")
			return
		}
		previous = ""
		if done {
			r.event(c, corev1.EventTypeNormal, "AgentTokenRolled", "every agent of the cluster takes its own token")
			log.Info("every agent takes the cluster's own token")
		} else {
			r.event(c, corev1.EventTypeWarning, "AgentTokenFallbackEnded",
				"the previous agent token is no longer sent; still refusing the cluster's own token: %s; not answering: %s",
				namesOrNone(refusing), namesOrNone(unreachable))
		}
	}

	next := metav1.Condition{Type: AgentTokenCondition, ObservedGeneration: c.Generation}
	switch {
	case done:
		next.Status, next.Reason, next.Message = metav1.ConditionTrue, AgentTokenOwn, "every agent takes the cluster's own token"
	case previous != "":
		next.Status, next.Reason = metav1.ConditionFalse, AgentTokenRolling
		next.Message = "agents still on the previous token: " + namesOrNone(refusing) + "; not answering: " + namesOrNone(unreachable)
	case len(refusing) > 0:
		next.Status, next.Reason = metav1.ConditionFalse, AgentTokenRefused
		next.Message = "agents refusing the cluster's own token: " + strings.Join(refusing, ", ")
	default:
		next.Status, next.Reason = metav1.ConditionFalse, AgentTokenUnreachable
		next.Message = "agents not answering: " + strings.Join(unreachable, ", ")
	}
	setCondition(&c.Status.Conditions, next)
}

func namesOrNone(names []string) string {
	if len(names) == 0 {
		return "none"
	}
	return strings.Join(names, ", ")
}
