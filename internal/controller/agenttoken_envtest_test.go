package controller

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	kividbv1alpha1 "github.com/kividbio/kividb-operator/api/v1alpha1"
	"github.com/kividbio/kividb-operator/internal/agentapi"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
)

// TestAgentTokenEnvtest runs the controller against a real API server:
// two clusters of the same name in two namespaces get two tokens, the
// operator's key reaches neither namespace, a cluster whose Secret holds
// another token (an upgrade from the shared one) moves to its own, and a
// cluster made again under its name gets a new one.
// It needs KUBEBUILDER_ASSETS="$(setup-envtest use -p path)".
func TestAgentTokenEnvtest(t *testing.T) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("KUBEBUILDER_ASSETS is not set; skipping the envtest test")
	}
	env := &envtest.Environment{
		CRDDirectoryPaths:     []string{filepath.Join("..", "..", "config", "crd", "bases")},
		ErrorIfCRDPathMissing: true,
	}
	cfg, err := env.Start()
	if err != nil {
		t.Fatalf("starting envtest: %v", err)
	}
	t.Cleanup(func() {
		if err := env.Stop(); err != nil {
			t.Logf("stopping envtest: %v", err)
		}
	})
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := kividbv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	c, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	for _, ns := range []string{"ops", "team-a", "team-b"} {
		if err := c.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}); err != nil {
			t.Fatal(err)
		}
	}
	// An operator Secret as 0.7.1 left it: the shared token only.
	const shared = "5ba7ed0000000000000000000000000000000000000000000000000000000000"
	if err := c.Create(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ops", Name: DefaultAgentTokenSecret},
		Data:       map[string][]byte{agentapi.TokenSecretKey: []byte(shared)},
	}); err != nil {
		t.Fatal(err)
	}
	key, err := EnsureAgentTokenKey(ctx, c, "ops", DefaultAgentTokenSecret)
	if err != nil || key == shared || len(key) != 64 {
		t.Fatalf("key: %v", err)
	}

	skipNameValidation := true
	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme:                 scheme,
		Metrics:                metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress: "0",
		Controller:             config.Controller{SkipNameValidation: &skipNameValidation},
	})
	if err != nil {
		t.Fatal(err)
	}
	events := record.NewFakeRecorder(1000)
	r := &KividbClusterReconciler{
		Client:   mgr.GetClient(),
		Scheme:   mgr.GetScheme(),
		Agent:    NewAgentClient(time.Second, key),
		Recorder: events,
	}
	if err := r.SetupWithManager(mgr); err != nil {
		t.Fatal(err)
	}
	stopped := make(chan struct{})
	t.Cleanup(func() { cancel(); <-stopped })
	go func() {
		defer close(stopped)
		if err := mgr.Start(ctx); err != nil {
			t.Errorf("manager: %v", err)
		}
	}()

	eventually := func(what string, cond func() bool) {
		t.Helper()
		for deadline := time.Now().Add(30 * time.Second); !cond(); time.Sleep(200 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("after 30s: %s", what)
			}
		}
	}
	makeCluster := func(ns string) *kividbv1alpha1.KividbCluster {
		cl := &kividbv1alpha1.KividbCluster{ObjectMeta: metav1.ObjectMeta{Name: "cache", Namespace: ns}}
		cl.Spec.Storage.Size = "1Gi"
		cl.Spec.Replicas = 1
		if err := c.Create(ctx, cl); err != nil {
			t.Fatal(err)
		}
		return cl
	}
	token := func(ns string) (string, *corev1.Secret) {
		var s corev1.Secret
		if err := c.Get(ctx, client.ObjectKey{Namespace: ns, Name: "cache-auth"}, &s); err != nil {
			return "", nil
		}
		return string(s.Data[agentapi.TokenSecretKey]), &s
	}

	a, b := makeCluster("team-a"), makeCluster("team-b")
	eventually("both auth Secrets are written", func() bool {
		ta, _ := token("team-a")
		tb, _ := token("team-b")
		return ta != "" && tb != ""
	})
	ta, _ := token("team-a")
	tb, _ := token("team-b")
	if ta == tb || ta != agentapi.ClusterToken(key, "team-a", "cache", string(a.UID)) || tb != agentapi.ClusterToken(key, "team-b", "cache", string(b.UID)) {
		t.Fatalf("tokens: %s %s", ta, tb)
	}
	for _, ns := range []string{"team-a", "team-b"} {
		var secrets corev1.SecretList
		if err := c.List(ctx, &secrets, client.InNamespace(ns)); err != nil {
			t.Fatal(err)
		}
		for _, s := range secrets.Items {
			for k, v := range s.Data {
				if k == agentapi.TokenKeySecretKey || strings.Contains(string(v), key) || strings.Contains(string(v), shared) {
					t.Errorf("%s/%s %s holds the operator's key or the shared token", ns, s.Name, k)
				}
			}
		}
	}
	eventually("team-a's cluster says its agents take its token", func() bool {
		var got kividbv1alpha1.KividbCluster
		_ = c.Get(ctx, client.ObjectKeyFromObject(a), &got)
		cond := findCondition(got.Status.Conditions, AgentTokenCondition)
		return cond != nil && cond.Status == metav1.ConditionTrue
	})

	// As after a downgrade and an upgrade again: the Secret holds the
	// shared token. The cluster's own is written back, the shared one kept
	// as the previous until the (here: no) agents take it, then dropped.
	_, s := token("team-a")
	s.Data[agentapi.TokenSecretKey] = []byte(shared)
	if err := c.Update(ctx, s); err != nil {
		t.Fatal(err)
	}
	eventually("the cluster's own token is back and the shared one gone", func() bool {
		tok, s := token("team-a")
		return tok == ta && s != nil && len(s.Data[agentapi.PreviousTokenSecretKey]) == 0
	})
	eventually("an AgentTokenRolled Event", func() bool {
		select {
		case ev := <-events.Events:
			return strings.Contains(ev, "AgentTokenRolled")
		default:
			return false
		}
	})

	// Made again under its name (with no garbage collector here, its old
	// Secret goes by hand): a new UID, a new token.
	if err := c.Delete(ctx, b); err != nil {
		t.Fatal(err)
	}
	_, old := token("team-b")
	if err := c.Delete(ctx, old); err != nil {
		t.Fatal(err)
	}
	eventually("the cluster is gone", func() bool {
		var got kividbv1alpha1.KividbCluster
		return c.Get(ctx, client.ObjectKeyFromObject(b), &got) != nil
	})
	b2 := makeCluster("team-b")
	eventually("the new cluster's Secret is written", func() bool {
		tok, _ := token("team-b")
		return tok != ""
	})
	if tok, _ := token("team-b"); tok == tb || tok != agentapi.ClusterToken(key, "team-b", "cache", string(b2.UID)) {
		t.Fatalf("made again: %s (was %s)", tok, tb)
	}
}
