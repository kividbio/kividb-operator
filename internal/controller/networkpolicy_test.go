package controller

import (
	"context"
	"testing"

	kividbv1alpha1 "github.com/kividbio/kividb-operator/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func TestParseAgentPeers(t *testing.T) {
	peers, err := ParseAgentPeers("ops/app.kubernetes.io/name=kividb-operator,app.kubernetes.io/instance=k; ops/app.kubernetes.io/name=kividb-operator-gui")
	if err != nil || len(peers) != 2 {
		t.Fatalf("%v %v", peers, err)
	}
	if peers[0].Namespace != "ops" || peers[0].Labels["app.kubernetes.io/instance"] != "k" || peers[1].Labels["app.kubernetes.io/name"] != "kividb-operator-gui" {
		t.Fatalf("%+v", peers)
	}
	for _, bad := range []string{"ops", "/a=b", "ops/", "ops/novalue"} {
		if _, err := ParseAgentPeers(bad); err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
	if peers, err := ParseAgentPeers(""); err != nil || len(peers) != 0 {
		t.Fatalf("empty: %v %v", peers, err)
	}
}

func TestAgentNetworkPolicy(t *testing.T) {
	c := shardedCluster("s", 2, 1)
	c.Spec.Monitoring.Enabled = true
	tls := &kividbv1alpha1.KividbConfig{Spec: kividbv1alpha1.KividbConfigSpec{TLS: &kividbv1alpha1.KividbTLSSpec{Enabled: true}}}
	peers := []AgentPeer{{Namespace: "ops", Labels: map[string]string{"app.kubernetes.io/name": "kividb-operator"}}}
	np := desiredAgentNetworkPolicy(c, tls, peers)

	if np.Spec.PodSelector.MatchLabels[kividbv1alpha1.ClusterLabel] != "s" || len(np.Spec.PolicyTypes) != 1 || np.Spec.PolicyTypes[0] != networkingv1.PolicyTypeIngress {
		t.Fatalf("selector/types: %+v", np.Spec)
	}
	rules := np.Spec.Ingress
	if len(rules) != 3 {
		t.Fatalf("rules: %+v", rules)
	}
	// The agent port: the backup Jobs of this cluster, and the peers.
	agent := rules[0]
	if len(agent.Ports) != 1 || agent.Ports[0].Port.IntVal != AgentPort || len(agent.From) != 2 {
		t.Fatalf("agent rule: %+v", agent)
	}
	if agent.From[0].PodSelector.MatchLabels["app.kubernetes.io/name"] != "kividb-backup" || agent.From[0].NamespaceSelector != nil {
		t.Fatalf("backup peer: %+v", agent.From[0])
	}
	if agent.From[1].NamespaceSelector.MatchLabels[corev1.LabelMetadataName] != "ops" {
		t.Fatalf("operator peer: %+v", agent.From[1])
	}
	// Everything between the cluster's own pods (replication, the bus).
	if len(rules[1].Ports) != 0 || rules[1].From[0].PodSelector.MatchLabels[kividbv1alpha1.ClusterLabel] != "s" {
		t.Fatalf("pod-to-pod rule: %+v", rules[1])
	}
	// The client ports from anywhere, the agent's not among them.
	var open []int32
	for _, p := range rules[2].Ports {
		open = append(open, p.Port.IntVal)
		if p.Port.IntVal == AgentPort {
			t.Fatal("the agent port is open to anyone")
		}
	}
	if len(rules[2].From) != 0 || len(open) != 3 || open[0] != 6380 || open[1] != 6443 || open[2] != ExporterPort {
		t.Fatalf("client ports %v, from %v", open, rules[2].From)
	}
}

func TestAgentNetworkPolicyOnlyWhenAsked(t *testing.T) {
	c := testCluster("demo")
	r := shardedReconciler(t, c)
	ctx := context.Background()
	if err := r.reconcileAgentNetworkPolicy(ctx, c, nil); err != nil {
		t.Fatal(err)
	}
	var list networkingv1.NetworkPolicyList
	if err := r.List(ctx, &list, client.InNamespace(c.Namespace)); err != nil || len(list.Items) != 0 {
		t.Fatalf("off: %v %v", list.Items, err)
	}
	r.AgentNetworkPolicy = true
	r.AgentPeers = []AgentPeer{{Namespace: "ops", Labels: map[string]string{"a": "b"}}}
	if err := r.reconcileAgentNetworkPolicy(ctx, c, nil); err != nil {
		t.Fatal(err)
	}
	if err := r.List(ctx, &list, client.InNamespace(c.Namespace)); err != nil || len(list.Items) != 1 || list.Items[0].Name != "demo-agent" {
		t.Fatalf("on: %v %v", list.Items, err)
	}
}

// With the option turned off, the policies the operator made are removed,
// and no other NetworkPolicy: not one of the user's that happens to carry
// the label, the name, or an owner of another kind.
func TestRemoveAgentNetworkPolicies(t *testing.T) {
	c := testCluster("demo")
	c.UID = "uid-demo"
	controls := true
	user := []client.Object{
		// The user's own, in the cluster's namespace.
		&networkingv1.NetworkPolicy{ObjectMeta: metav1.ObjectMeta{Name: "deny-all", Namespace: c.Namespace}},
		// The operator's label and the right name, but no owner.
		&networkingv1.NetworkPolicy{ObjectMeta: metav1.ObjectMeta{Name: "other-agent", Namespace: c.Namespace,
			Labels: map[string]string{"app.kubernetes.io/managed-by": managedByValue}}},
		// Controlled by a KividbCluster, but not named after it.
		&networkingv1.NetworkPolicy{ObjectMeta: metav1.ObjectMeta{Name: "extra", Namespace: c.Namespace,
			Labels:          map[string]string{"app.kubernetes.io/managed-by": managedByValue},
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(c, kividbv1alpha1.GroupVersion.WithKind("KividbCluster"))}}},
		// Named like one, owned by something else.
		&networkingv1.NetworkPolicy{ObjectMeta: metav1.ObjectMeta{Name: "demo-agent", Namespace: "elsewhere",
			Labels:          map[string]string{"app.kubernetes.io/managed-by": managedByValue},
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "Deployment", Name: "demo", UID: "u", Controller: &controls}}}},
	}
	r := shardedReconciler(t, append([]client.Object{c}, user...)...)
	ctx := context.Background()
	r.AgentNetworkPolicy = true
	r.AgentPeers = []AgentPeer{{Namespace: "ops", Labels: map[string]string{"a": "b"}}}
	if err := r.reconcileAgentNetworkPolicy(ctx, c, nil); err != nil {
		t.Fatal(err)
	}

	removed, err := RemoveAgentNetworkPolicies(ctx, r.Client, nil)
	if err != nil || len(removed) != 1 || removed[0] != c.Namespace+"/demo-agent" {
		t.Fatalf("removed %v, %v", removed, err)
	}
	var list networkingv1.NetworkPolicyList
	if err := r.List(ctx, &list); err != nil {
		t.Fatal(err)
	}
	if len(list.Items) != len(user) {
		t.Fatalf("left %d NetworkPolicies, want the user's %d", len(list.Items), len(user))
	}
	for _, np := range list.Items {
		if np.Namespace == c.Namespace && np.Name == "demo-agent" {
			t.Fatal("the operator's policy is left")
		}
	}
	// Limited to the watched namespaces, and nothing left to remove.
	if removed, err := RemoveAgentNetworkPolicies(ctx, r.Client, []string{c.Namespace}); err != nil || len(removed) != 0 {
		t.Fatalf("second run removed %v, %v", removed, err)
	}
}
