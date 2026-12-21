package controller

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	kividbv1alpha1 "github.com/kividbio/kividb-operator/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/record"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
)

// TestServiceMetadataEnvtest runs the KividbCluster controller against a
// real API server (#124). A label or annotation someone else puts on one
// of the cluster's Services stays, on a replicated cluster and a sharded
// one, and the Service is not written again for it. A spec.services
// annotation is set, and removed once the spec drops it.
// It needs KUBEBUILDER_ASSETS="$(setup-envtest use -p path)".
func TestServiceMetadataEnvtest(t *testing.T) {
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
		Agent:    NewAgentClient(time.Second, "test-token"),
		Recorder: events,
	}
	if err := r.SetupWithManager(mgr); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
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
	getSvc := func(name string) *corev1.Service {
		var svc corev1.Service
		if err := c.Get(ctx, client.ObjectKey{Namespace: "default", Name: name}, &svc); err != nil {
			return nil
		}
		return &svc
	}
	// writeSvc changes a Service as another writer would, on its latest
	// copy, again on a conflict with the controller.
	writeSvc := func(name string, change func(*corev1.Service)) {
		t.Helper()
		if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
			var svc corev1.Service
			if err := c.Get(ctx, client.ObjectKey{Namespace: "default", Name: name}, &svc); err != nil {
				return err
			}
			change(&svc)
			return c.Update(ctx, &svc)
		}); err != nil {
			t.Fatalf("updating Service %s: %v", name, err)
		}
	}
	// settled checks that a Service keeps the resourceVersion it has, so
	// the controller does not write it again.
	settled := func(name string) {
		t.Helper()
		rv := getSvc(name).ResourceVersion
		time.Sleep(3 * time.Second)
		if got := getSvc(name).ResourceVersion; got != rv {
			t.Fatalf("Service %s was written again: resourceVersion %s, then %s", name, rv, got)
		}
	}

	// A replicated cluster, with an annotation on its master Service.
	rep := &kividbv1alpha1.KividbCluster{ObjectMeta: metav1.ObjectMeta{Name: "rep", Namespace: "default"}}
	rep.Spec.Storage.Size = "1Gi"
	rep.Spec.Replicas = 1
	rep.Spec.Services.Master.Annotations = map[string]string{"lb": "nlb"}
	if err := c.Create(ctx, rep); err != nil {
		t.Fatal(err)
	}
	master, headless := masterServiceName(rep), headlessServiceName(rep)
	eventually("the master Service has the spec's annotation", func() bool {
		svc := getSvc(master)
		return svc != nil && svc.Annotations["lb"] == "nlb"
	})
	eventually("the headless Service is made", func() bool { return getSvc(headless) != nil })

	// Another writer's annotation and label stay.
	writeSvc(master, func(s *corev1.Service) {
		s.Annotations["external-dns.alpha.kubernetes.io/hostname"] = "db.example.com"
	})
	writeSvc(headless, func(s *corev1.Service) {
		s.Labels["team"] = "payments"
		if s.Annotations == nil {
			s.Annotations = map[string]string{}
		}
		s.Annotations["theirs"] = "y"
	})
	settled(master)
	settled(headless)
	if got := getSvc(master).Annotations; got["external-dns.alpha.kubernetes.io/hostname"] != "db.example.com" || got["lb"] != "nlb" {
		t.Fatalf("master Service annotations %v, want external-dns and lb kept", got)
	}
	if got := getSvc(headless); got.Labels["team"] != "payments" || got.Annotations["theirs"] != "y" || got.Labels[kividbv1alpha1.ClusterLabel] != "rep" {
		t.Fatalf("headless Service labels %v, annotations %v: want team, theirs and the operator's labels", got.Labels, got.Annotations)
	}

	// The spec drops lb for lb2: lb goes, external-dns stays.
	if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		if err := c.Get(ctx, client.ObjectKeyFromObject(rep), rep); err != nil {
			return err
		}
		rep.Spec.Services.Master.Annotations = map[string]string{"lb2": "x"}
		return c.Update(ctx, rep)
	}); err != nil {
		t.Fatal(err)
	}
	eventually("the master Service drops lb and takes lb2", func() bool {
		a := getSvc(master).Annotations
		_, lb := a["lb"]
		return !lb && a["lb2"] == "x"
	})
	if got := getSvc(master).Annotations["external-dns.alpha.kubernetes.io/hostname"]; got != "db.example.com" {
		t.Fatalf("external-dns annotation %q after the spec changed, want db.example.com", got)
	}

	// A sharded cluster: a label on a shard's Service stays, and the
	// operator's own label on it wins.
	shards := int32(2)
	shd := &kividbv1alpha1.KividbCluster{ObjectMeta: metav1.ObjectMeta{Name: "shd", Namespace: "default"}}
	shd.Spec.Storage.Size = "1Gi"
	shd.Spec.Shards = &shards
	if err := c.Create(ctx, shd); err != nil {
		t.Fatal(err)
	}
	shard0 := shardServiceName(shd, 0)
	eventually("shard Service "+shard0+" is made", func() bool { return getSvc(shard0) != nil })
	writeSvc(shard0, func(s *corev1.Service) {
		s.Labels["team"] = "payments"
		s.Labels[ShardLabel] = "9"
	})
	eventually("the shard Service's kividb.io/shard is 0 again", func() bool { return getSvc(shard0).Labels[ShardLabel] == "0" })
	settled(shard0)
	if got := getSvc(shard0).Labels["team"]; got != "payments" {
		t.Fatalf("shard Service label team=%q, want payments", got)
	}
}
