package controller

import (
	"context"
	"fmt"
	"sort"
	"strings"

	kividbv1alpha1 "github.com/kividbio/kividb-operator/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

// isAgentNetworkPolicy: np is one the operator made, with
// --agent-network-policy, for a KividbCluster: labelled as managed by the
// operator, controlled by a KividbCluster, and named after it.
func isAgentNetworkPolicy(np *networkingv1.NetworkPolicy) bool {
	if np.Labels["app.kubernetes.io/managed-by"] != managedByValue {
		return false
	}
	ref := metav1.GetControllerOf(np)
	if ref == nil || ref.Kind != "KividbCluster" {
		return false
	}
	gv, err := schema.ParseGroupVersion(ref.APIVersion)
	return err == nil && gv.Group == kividbv1alpha1.GroupVersion.Group && np.Name == ref.Name+"-agent"
}

// RemoveAgentNetworkPolicies deletes the agent NetworkPolicies the
// operator made while --agent-network-policy was on (see
// isAgentNetworkPolicy), in namespaces (every namespace when empty), and
// returns their namespace/names. No other NetworkPolicy is touched. It
// runs once, at startup with the option off; it needs list and delete on
// networkpolicies, and c should be a direct client, so that no
// NetworkPolicy informer is started.
func RemoveAgentNetworkPolicies(ctx context.Context, c client.Client, namespaces []string) ([]string, error) {
	if len(namespaces) == 0 {
		namespaces = []string{metav1.NamespaceAll}
	}
	var removed []string
	for _, ns := range namespaces {
		var list networkingv1.NetworkPolicyList
		if err := c.List(ctx, &list, client.InNamespace(ns), client.MatchingLabels{"app.kubernetes.io/managed-by": managedByValue}); err != nil {
			return removed, fmt.Errorf("listing NetworkPolicies: %w", err)
		}
		for i := range list.Items {
			np := &list.Items[i]
			if !isAgentNetworkPolicy(np) {
				continue
			}
			uid := np.UID
			if err := c.Delete(ctx, np, client.Preconditions{UID: &uid}); client.IgnoreNotFound(err) != nil {
				return removed, fmt.Errorf("deleting NetworkPolicy %s/%s: %w", np.Namespace, np.Name, err)
			}
			removed = append(removed, np.Namespace+"/"+np.Name)
		}
	}
	return removed, nil
}

// AgentPeer is a set of pods allowed to reach the agent port of every
// cluster's pods when the agent NetworkPolicy is on: the pods in
// Namespace with all of Labels.
type AgentPeer struct {
	Namespace string
	Labels    map[string]string
}

// ParseAgentPeers reads --agent-network-policy-peers: peers separated by
// ';', each "namespace/key=value,key=value".
func ParseAgentPeers(s string) ([]AgentPeer, error) {
	var out []AgentPeer
	for _, part := range strings.Split(s, ";") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		ns, sel, ok := strings.Cut(part, "/")
		if !ok || ns == "" || sel == "" {
			return nil, fmt.Errorf("agent network policy peer %q: want namespace/key=value[,key=value]", part)
		}
		labels := map[string]string{}
		for _, kv := range strings.Split(sel, ",") {
			k, v, ok := strings.Cut(strings.TrimSpace(kv), "=")
			if !ok || k == "" {
				return nil, fmt.Errorf("agent network policy peer %q: label %q is not key=value", part, kv)
			}
			labels[k] = v
		}
		out = append(out, AgentPeer{Namespace: ns, Labels: labels})
	}
	return out, nil
}

// agentNetworkPolicyName is the name of c's agent NetworkPolicy.
func agentNetworkPolicyName(c *kividbv1alpha1.KividbCluster) string { return c.Name + "-agent" }

// openPorts are the ports c's pods serve to anyone: the engine's, its TLS
// port (as its Services have them), and the exporter's with
// spec.monitoring.enabled.
func openPorts(c *kividbv1alpha1.KividbCluster, kdbConfig *kividbv1alpha1.KividbConfig) []int32 {
	var ports []int32
	for _, p := range clientPorts(c, kdbConfig) {
		ports = append(ports, p.TargetPort.IntVal)
	}
	if c.Spec.Monitoring.Enabled {
		ports = append(ports, ExporterPort)
	}
	return ports
}

// desiredAgentNetworkPolicy lets only peers, and the cluster's own backup
// Jobs, reach the agent port of c's pods. Since a NetworkPolicy that
// selects a pod refuses whatever no policy allows, it also lets through
// what reached the pods before: everything from the cluster's own pods
// (replication, the cluster bus) and the client ports from anywhere.
func desiredAgentNetworkPolicy(c *kividbv1alpha1.KividbCluster, kdbConfig *kividbv1alpha1.KividbConfig, peers []AgentPeer) *networkingv1.NetworkPolicy {
	tcp := corev1.ProtocolTCP
	agentPort := intstr.FromInt32(AgentPort)
	agentFrom := []networkingv1.NetworkPolicyPeer{
		// The backup-trigger Job, in the cluster's namespace.
		{PodSelector: &metav1.LabelSelector{MatchLabels: backupLabels(c)}},
	}
	for _, p := range peers {
		agentFrom = append(agentFrom, networkingv1.NetworkPolicyPeer{
			NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{corev1.LabelMetadataName: p.Namespace}},
			PodSelector:       &metav1.LabelSelector{MatchLabels: p.Labels},
		})
	}
	var clients []networkingv1.NetworkPolicyPort
	for _, port := range openPorts(c, kdbConfig) {
		p := intstr.FromInt32(port)
		clients = append(clients, networkingv1.NetworkPolicyPort{Protocol: &tcp, Port: &p})
	}
	sort.Slice(clients, func(i, j int) bool { return clients[i].Port.IntVal < clients[j].Port.IntVal })
	return &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{
			Name:      agentNetworkPolicyName(c),
			Namespace: c.Namespace,
			Labels:    commonLabels(c),
		},
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{MatchLabels: selectorLabels(c)},
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress},
			Ingress: []networkingv1.NetworkPolicyIngressRule{
				{Ports: []networkingv1.NetworkPolicyPort{{Protocol: &tcp, Port: &agentPort}}, From: agentFrom},
				{From: []networkingv1.NetworkPolicyPeer{{PodSelector: &metav1.LabelSelector{MatchLabels: selectorLabels(c)}}}},
				{Ports: clients},
			},
		},
	}
}

// reconcileAgentNetworkPolicy writes c's agent NetworkPolicy when
// AgentNetworkPolicy is on (--agent-network-policy); the controller then
// watches the policies it owns, so an edit or a delete by hand is put
// back. Off, nothing is written here: RemoveAgentNetworkPolicies removes,
// once at startup, the policies the operator made while it was on.
func (r *KividbClusterReconciler) reconcileAgentNetworkPolicy(ctx context.Context, c *kividbv1alpha1.KividbCluster, kdbConfig *kividbv1alpha1.KividbConfig) error {
	if !r.AgentNetworkPolicy {
		return nil
	}
	desired := desiredAgentNetworkPolicy(c, kdbConfig, r.AgentPeers)
	np := &networkingv1.NetworkPolicy{ObjectMeta: metav1.ObjectMeta{Name: desired.Name, Namespace: desired.Namespace}}
	_, err := controllerutil.CreateOrUpdate(ctx, r.Client, np, func() error {
		np.Labels = desired.Labels
		np.Spec = desired.Spec
		return controllerutil.SetControllerReference(c, np, r.scheme())
	})
	return err
}
