package controller

import (
	"context"
	"fmt"
	"sort"
	"strings"

	kividbv1alpha1 "github.com/kividbio/kividb-operator/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

// ServiceAnnotationsAnnotation records, on a Service, the annotation keys
// the operator set on it from spec.services, sorted and comma-separated
// (#124). A key in the record that the spec no longer has is removed from
// the Service; a key not in it belongs to someone else and is left alone.
const ServiceAnnotationsAnnotation = "kividb.io/service-annotations"

// desiredHeadlessService backs the StatefulSet's stable network identity
// (pod-name.<headless>.<ns>.svc.cluster.local). It selects every pod in the
// cluster regardless of role.
func desiredHeadlessService(c *kividbv1alpha1.KividbCluster, kdbConfig *kividbv1alpha1.KividbConfig) *corev1.Service {
	ports := []corev1.ServicePort{
		{Name: KividbPortName, Port: getPort(c), TargetPort: intstr.FromInt32(getPort(c))},
		{Name: AgentPortName, Port: AgentPort, TargetPort: intstr.FromInt32(AgentPort)},
	}
	if tls := tlsServicePort(kdbConfig); tls != nil {
		ports = append(ports, *tls)
	}
	if c.Spec.Monitoring.Enabled {
		ports = append(ports, corev1.ServicePort{Name: ExporterPortName, Port: ExporterPort, TargetPort: intstr.FromInt32(ExporterPort)})
	}

	labels := commonLabels(c)
	// The ServiceMonitor scrapes Services with this label: the headless one
	// has every pod, once.
	labels[ServiceKindLabel] = "headless"
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      headlessServiceName(c),
			Namespace: c.Namespace,
			Labels:    labels,
		},
		Spec: corev1.ServiceSpec{
			ClusterIP:                corev1.ClusterIPNone,
			Selector:                 selectorLabels(c),
			PublishNotReadyAddresses: true,
			Ports:                    ports,
		},
	}
}

// desiredRoleService builds either the master or replica Service. Both
// select purely on kividbv1alpha1.RoleLabel, which the controller moves
// between pods on failover -- the Service objects themselves never change
// during a failover.
func desiredRoleService(c *kividbv1alpha1.KividbCluster, kdbConfig *kividbv1alpha1.KividbConfig, role kividbv1alpha1.NodeRole, name string, spec kividbv1alpha1.ServiceSpec) *corev1.Service {
	selector := selectorLabels(c)
	selector[kividbv1alpha1.RoleLabel] = string(role)

	svcType := spec.Type
	if svcType == "" {
		svcType = corev1.ServiceTypeClusterIP
	}

	svc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:        name,
			Namespace:   c.Namespace,
			Labels:      commonLabels(c),
			Annotations: spec.Annotations,
		},
		Spec: corev1.ServiceSpec{
			Type:     svcType,
			Selector: selector,
			// The client port only. The agent's port is on the headless
			// Service alone: these Services are the ones clients (and, as a
			// LoadBalancer or NodePort, the outside) reach.
			Ports: []corev1.ServicePort{
				{Name: KividbPortName, Port: getPort(c), TargetPort: intstr.FromInt32(getPort(c))},
			},
		},
	}

	if tls := tlsServicePort(kdbConfig); tls != nil {
		svc.Spec.Ports = append(svc.Spec.Ports, *tls)
	}

	if svcType == corev1.ServiceTypeLoadBalancer {
		svc.Spec.LoadBalancerIP = spec.LoadBalancerIP //nolint:staticcheck // still the simplest cross-provider way to request a static IP
		svc.Spec.LoadBalancerSourceRanges = spec.LoadBalancerSourceRanges
	}

	return svc
}

func desiredMasterService(c *kividbv1alpha1.KividbCluster, kdbConfig *kividbv1alpha1.KividbConfig) *corev1.Service {
	return desiredRoleService(c, kdbConfig, kividbv1alpha1.RoleMaster, masterServiceName(c), c.Spec.Services.Master)
}

func desiredReplicaService(c *kividbv1alpha1.KividbCluster, kdbConfig *kividbv1alpha1.KividbConfig) *corev1.Service {
	return desiredRoleService(c, kdbConfig, kividbv1alpha1.RoleReplica, replicaServiceName(c), c.Spec.Services.Replicas)
}

// tlsServicePort is the TLS listener's port on the Services, when the
// cluster's KividbConfig enables TLS. The pods always listened on it, but no
// Service carried it, so a TLS client could reach kividb only by pod IP.
func tlsServicePort(kdbConfig *kividbv1alpha1.KividbConfig) *corev1.ServicePort {
	tls := kividbTLSSpec(kdbConfig)
	if tls == nil || !tls.Enabled {
		return nil
	}
	port := tls.Port
	if port == 0 {
		port = 6443
	}
	return &corev1.ServicePort{Name: "tls", Port: port, TargetPort: intstr.FromInt32(port)}
}

// applyService creates or updates one of the cluster's Services, replicated
// or sharded. Its spec is the operator's; its labels and annotations are
// merged (mergeServiceMetadata), so what others put there stays, and a
// write of theirs does not start a reconcile that undoes it (#124).
func (r *KividbClusterReconciler) applyService(ctx context.Context, c *kividbv1alpha1.KividbCluster, desired *corev1.Service) error {
	svc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: desired.Name, Namespace: c.Namespace}}
	_, err := controllerutil.CreateOrUpdate(ctx, r.Client, svc, func() error {
		mergeServiceMetadata(svc, desired)
		svc.Spec.Type = desired.Spec.Type
		svc.Spec.Selector = desired.Spec.Selector
		svc.Spec.Ports = desired.Spec.Ports
		svc.Spec.PublishNotReadyAddresses = desired.Spec.PublishNotReadyAddresses
		if desired.Spec.ClusterIP == corev1.ClusterIPNone {
			svc.Spec.ClusterIP = corev1.ClusterIPNone
		}
		// Empty on every ClusterIP Service: the API server refuses source
		// ranges on any other type.
		svc.Spec.LoadBalancerIP = desired.Spec.LoadBalancerIP //nolint:staticcheck
		svc.Spec.LoadBalancerSourceRanges = desired.Spec.LoadBalancerSourceRanges
		return controllerutil.SetControllerReference(c, svc, r.scheme())
	})
	if err != nil {
		return fmt.Errorf("service %s: %w", desired.Name, err)
	}
	return nil
}

// mergeServiceMetadata puts desired's labels and annotations on svc and
// leaves every other key on it as it is.
//
// Labels: desired's are set, and win over another value.
//
// Annotations: desired's (from spec.services) are set and win, and their
// keys are recorded in ServiceAnnotationsAnnotation, so that a key the spec
// drops is removed. A Service an older operator made has no record, but
// its annotations were replaced with desired's on every pass: desired's
// keys are taken as the record, and nothing someone else set since is
// removed.
func mergeServiceMetadata(svc, desired *corev1.Service) {
	for k, v := range desired.Labels {
		if svc.Labels == nil {
			svc.Labels = map[string]string{}
		}
		svc.Labels[k] = v
	}

	var owned []string
	if rec, ok := svc.Annotations[ServiceAnnotationsAnnotation]; ok {
		owned = strings.Split(rec, ",")
	} else {
		owned = serviceAnnotationKeys(desired.Annotations)
	}
	for _, k := range owned {
		if _, keep := desired.Annotations[k]; !keep {
			delete(svc.Annotations, k)
		}
	}
	keys := serviceAnnotationKeys(desired.Annotations)
	for _, k := range keys {
		if svc.Annotations == nil {
			svc.Annotations = map[string]string{}
		}
		svc.Annotations[k] = desired.Annotations[k]
	}
	if len(keys) == 0 {
		delete(svc.Annotations, ServiceAnnotationsAnnotation)
	} else {
		svc.Annotations[ServiceAnnotationsAnnotation] = strings.Join(keys, ",")
	}
}

// serviceAnnotationKeys are the keys of a, sorted, without the record's
// own key: the spec cannot set it.
func serviceAnnotationKeys(a map[string]string) []string {
	keys := make([]string, 0, len(a))
	for k := range a {
		if k != "" && k != ServiceAnnotationsAnnotation {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	return keys
}
