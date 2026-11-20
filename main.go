// Command kividb-operator runs the KividbCluster controller manager.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"time"

	kividbv1alpha1 "github.com/kividbio/kividb-operator/api/v1alpha1"
	"github.com/kividbio/kividb-operator/internal/controller"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
)

var scheme = runtime.NewScheme()

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(kividbv1alpha1.AddToScheme(scheme))
}

func main() {
	var metricsAddr string
	var probeAddr string
	var enableLeaderElection bool
	var agentTimeout time.Duration

	flag.StringVar(&metricsAddr, "metrics-bind-address", ":8080", "The address the metrics endpoint binds to.")
	flag.StringVar(&probeAddr, "health-probe-bind-address", ":8081", "The address the probe endpoint binds to.")
	flag.BoolVar(&enableLeaderElection, "leader-elect", false,
		"Enable leader election for controller manager. Enabling this will ensure there is only one active controller manager.")
	flag.DurationVar(&agentTimeout, "agent-timeout", 5*time.Second, "Per-call timeout when the controller talks to a pod's agent sidecar.")
	var defaultAgentImage string
	flag.StringVar(&defaultAgentImage, "default-agent-image", "",
		"Agent sidecar image for KividbClusters that do not set spec.agentImage (default: "+controller.DefaultAgentImage+").")
	var agentNetworkPolicy bool
	var agentPeers string
	flag.BoolVar(&agentNetworkPolicy, "agent-network-policy", false,
		"Give each KividbCluster a NetworkPolicy that lets only --agent-network-policy-peers and the cluster's backup Jobs reach its agents. Needs RBAC on networking.k8s.io networkpolicies.")
	flag.StringVar(&agentPeers, "agent-network-policy-peers", "",
		"With --agent-network-policy: the pods allowed to reach every cluster's agents, as namespace/key=value[,key=value], separated by ';' (the operator's, the GUI's, Prometheus' if it scrapes the agents).")
	var agentTokenSecret string
	flag.StringVar(&agentTokenSecret, "agent-token-secret", controller.DefaultAgentTokenSecret,
		"Secret, in the operator's namespace (POD_NAMESPACE), holding the key each cluster's agent token is derived from; created, or given a key, with a random one if it has none. The key never leaves this Secret.")

	opts := zap.Options{Development: false}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()
	controller.SetDefaultAgentImage(defaultAgentImage)

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))

	// WATCH_NAMESPACE (comma-separated; OLM sets it from the OperatorGroup)
	// limits the manager to those namespaces. Unset means every namespace.
	watchNamespaces, err := controller.ParseWatchNamespaces(os.Getenv("WATCH_NAMESPACE"))
	if err != nil {
		ctrl.Log.Error(err, "unable to read the namespaces to watch")
		os.Exit(1)
	}
	if len(watchNamespaces) == 0 {
		ctrl.Log.Info("watching every namespace")
	} else {
		ctrl.Log.Info("watching only these namespaces", "namespaces", watchNamespaces)
	}

	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), managerOptions(metricsAddr, probeAddr, enableLeaderElection, watchNamespaces))
	if err != nil {
		ctrl.Log.Error(err, "unable to start manager")
		os.Exit(1)
	}

	// The agent token key, read (or made) before the manager starts: every
	// call to an agent needs a token derived from it. The manager's own client reads from a
	// cache that is not running yet, so this uses a direct one.
	namespace := os.Getenv("POD_NAMESPACE")
	if namespace == "" {
		namespace = "kividb-operator-system"
	}
	direct, err := client.New(mgr.GetConfig(), client.Options{Scheme: scheme})
	if err != nil {
		ctrl.Log.Error(err, "unable to build a Kubernetes client")
		os.Exit(1)
	}
	agentTokenKey, err := controller.EnsureAgentTokenKey(context.Background(), direct, namespace, agentTokenSecret)
	if err != nil {
		ctrl.Log.Error(err, "unable to read or create the agent token key")
		os.Exit(1)
	}

	peers, err := controller.ParseAgentPeers(agentPeers)
	if err == nil && agentNetworkPolicy && len(peers) == 0 {
		err = fmt.Errorf("--agent-network-policy needs --agent-network-policy-peers: without them not even the operator could reach the agents")
	}
	if err != nil {
		ctrl.Log.Error(err, "unable to read the agent network policy peers")
		os.Exit(1)
	}

	if !agentNetworkPolicy {
		// Turned off: remove the agent NetworkPolicies the operator made
		// while it was on (only those), once, as the leader. Through the
		// direct client, so that no NetworkPolicy informer is started.
		if err := mgr.Add(manager.RunnableFunc(func(ctx context.Context) error {
			removed, err := controller.RemoveAgentNetworkPolicies(ctx, direct, watchNamespaces)
			if len(removed) > 0 {
				ctrl.Log.Info("--agent-network-policy is off: removed the agent NetworkPolicies made while it was on", "networkPolicies", removed)
			}
			if err != nil {
				ctrl.Log.Error(err, "--agent-network-policy is off, but the agent NetworkPolicies made while it was on (<cluster>-agent) could not be removed: grant list and delete on networkpolicies, or delete them by hand")
			}
			return nil
		})); err != nil {
			ctrl.Log.Error(err, "unable to add the agent NetworkPolicy cleanup")
			os.Exit(1)
		}
	}

	if err := controller.SetupConfigIndexes(context.Background(), mgr.GetFieldIndexer()); err != nil {
		ctrl.Log.Error(err, "unable to set up config field indexers")
		os.Exit(1)
	}

	reconciler := &controller.KividbClusterReconciler{
		Client:             mgr.GetClient(),
		Scheme:             mgr.GetScheme(),
		Agent:              controller.NewAgentClient(agentTimeout, agentTokenKey),
		AgentNetworkPolicy: agentNetworkPolicy,
		AgentPeers:         peers,
		Recorder:           mgr.GetEventRecorderFor("kividb-operator"),
	}
	if err := reconciler.SetupWithManager(mgr); err != nil {
		ctrl.Log.Error(err, "unable to create controller", "controller", "KividbCluster")
		os.Exit(1)
	}

	if err := controller.SetupConfigUsageControllers(mgr); err != nil {
		ctrl.Log.Error(err, "unable to set up config usage controllers")
		os.Exit(1)
	}

	// The KividbDbOps CRD is newer than the others, and `helm upgrade` never
	// installs or updates CRDs, so an upgraded installation can be missing
	// it. A controller whose kind is not served never syncs its cache, and
	// that takes the whole manager down after the sync timeout -- failover
	// for every cluster included. Run without DbOps instead.
	dbopsGK := kividbv1alpha1.GroupVersion.WithKind("KividbDbOps").GroupKind()
	if _, err := mgr.GetRESTMapper().RESTMapping(dbopsGK, kividbv1alpha1.GroupVersion.Version); err != nil {
		if !meta.IsNoMatchError(err) {
			ctrl.Log.Error(err, "unable to look up the KividbDbOps CRD")
			os.Exit(1)
		}
		ctrl.Log.Error(err, "the KividbDbOps CRD is not installed: KividbDbOps objects will not be processed. "+
			"Apply the chart's crds/ directory (kubectl apply -f charts/kividb-operator/crds/) and restart the operator to enable them.")
	} else {
		dbopsReconciler := &controller.KividbDbOpsReconciler{
			Client: mgr.GetClient(),
			Scheme: mgr.GetScheme(),
		}
		if err := dbopsReconciler.SetupWithManager(mgr); err != nil {
			ctrl.Log.Error(err, "unable to create controller", "controller", "KividbDbOps")
			os.Exit(1)
		}
	}

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		ctrl.Log.Error(err, "unable to set up health check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		ctrl.Log.Error(err, "unable to set up ready check")
		os.Exit(1)
	}

	ctrl.Log.Info("starting kividb-operator manager")
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		ctrl.Log.Error(err, "problem running manager")
		os.Exit(1)
	}
}

// managerOptions builds the manager's options. watchNamespaces limits its
// cache; nil means every namespace.
func managerOptions(metricsAddr, probeAddr string, leaderElection bool, watchNamespaces []string) ctrl.Options {
	return ctrl.Options{
		Scheme:                 scheme,
		Cache:                  controller.WatchNamespacesCacheOptions(watchNamespaces),
		Metrics:                metricsserver.Options{BindAddress: metricsAddr},
		HealthProbeBindAddress: probeAddr,
		LeaderElection:         leaderElection,
		LeaderElectionID:       "kividb-operator-leader.kividb.io",
		// client-go's default spam filter lets 25 Events through per object,
		// then one every 5 minutes: a sharded cluster's rollout uses that up,
		// and the Events after it (PasswordChanged, a failover) were dropped.
		EventBroadcaster: record.NewBroadcasterWithCorrelatorOptions(controller.EventCorrelatorOptions()), //nolint:staticcheck // the only way to tune the spam filter
	}
}
