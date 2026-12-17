package controller

import (
	"reflect"
	"testing"

	kividbv1alpha1 "github.com/kividbio/kividb-operator/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
)

func servicePort(svc *corev1.Service, name string) *corev1.ServicePort {
	for i := range svc.Spec.Ports {
		if svc.Spec.Ports[i].Name == name {
			return &svc.Spec.Ports[i]
		}
	}
	return nil
}

// With TLS on, every Service carries the TLS port: clients could otherwise
// reach the TLS listener only by pod IP.
func TestServicesCarryTheTLSPort(t *testing.T) {
	t.Parallel()
	c := testCluster("demo")
	tls := &kividbv1alpha1.KividbConfig{
		Spec: kividbv1alpha1.KividbConfigSpec{
			TLS: &kividbv1alpha1.KividbTLSSpec{Enabled: true, Port: 6444},
		},
	}
	for _, svc := range []*corev1.Service{
		desiredHeadlessService(c, tls), desiredMasterService(c, tls), desiredReplicaService(c, tls),
	} {
		p := servicePort(svc, "tls")
		if p == nil || p.Port != 6444 || p.TargetPort.IntValue() != 6444 {
			t.Fatalf("%s: want a tls port 6444, got %+v", svc.Name, svc.Spec.Ports)
		}
	}
	for _, svc := range []*corev1.Service{
		desiredHeadlessService(c, nil), desiredMasterService(c, nil), desiredReplicaService(c, nil),
	} {
		if servicePort(svc, "tls") != nil {
			t.Fatalf("%s: no TLS, no tls port, got %+v", svc.Name, svc.Spec.Ports)
		}
	}
}

// A Service's labels and annotations are merged, not replaced (#124): the
// operator's win, a key the spec drops is removed, and every other key is
// left as it is.
func TestMergeServiceMetadata(t *testing.T) {
	t.Parallel()
	opLabels := map[string]string{"app.kubernetes.io/instance": "demo", ServiceKindLabel: "headless"}
	cases := []struct {
		name            string
		labels, annots  map[string]string // on the Service
		desired         map[string]string // spec.services annotations
		wantLabels      map[string]string
		wantAnnotations map[string]string
	}{{
		name:            "a new Service gets the operator's labels and the spec's annotations",
		desired:         map[string]string{"lb": "nlb"},
		wantLabels:      opLabels,
		wantAnnotations: map[string]string{"lb": "nlb", ServiceAnnotationsAnnotation: "lb"},
	}, {
		name:            "no annotations wanted, none there: no record",
		wantLabels:      opLabels,
		wantAnnotations: nil,
	}, {
		name:            "another writer's label and annotation stay",
		labels:          map[string]string{"team": "payments"},
		annots:          map[string]string{"external-dns.alpha.kubernetes.io/hostname": "db.example.com", "lb": "nlb", ServiceAnnotationsAnnotation: "lb"},
		desired:         map[string]string{"lb": "nlb"},
		wantLabels:      map[string]string{"app.kubernetes.io/instance": "demo", ServiceKindLabel: "headless", "team": "payments"},
		wantAnnotations: map[string]string{"external-dns.alpha.kubernetes.io/hostname": "db.example.com", "lb": "nlb", ServiceAnnotationsAnnotation: "lb"},
	}, {
		name:       "the operator's labels win over another value",
		labels:     map[string]string{"app.kubernetes.io/instance": "other", ServiceKindLabel: "pod"},
		wantLabels: opLabels,
	}, {
		name:            "the spec's annotations win over another value",
		annots:          map[string]string{"lb": "clb"},
		desired:         map[string]string{"lb": "nlb"},
		wantLabels:      opLabels,
		wantAnnotations: map[string]string{"lb": "nlb", ServiceAnnotationsAnnotation: "lb"},
	}, {
		name:            "a key the spec drops is removed, another writer's stays",
		annots:          map[string]string{"lb": "nlb", "old": "x", "theirs": "y", ServiceAnnotationsAnnotation: "lb,old"},
		desired:         map[string]string{"lb": "nlb"},
		wantLabels:      opLabels,
		wantAnnotations: map[string]string{"lb": "nlb", "theirs": "y", ServiceAnnotationsAnnotation: "lb"},
	}, {
		name:            "the spec drops its last key: the record goes too",
		annots:          map[string]string{"lb": "nlb", "theirs": "y", ServiceAnnotationsAnnotation: "lb"},
		wantLabels:      opLabels,
		wantAnnotations: map[string]string{"theirs": "y"},
	}, {
		// An older operator replaced the annotations with the spec's on
		// every pass, so with no record they are the spec's.
		name:            "upgrade: no record, the spec's keys are taken as one",
		annots:          map[string]string{"lb": "nlb", "b": "2"},
		desired:         map[string]string{"lb": "nlb", "b": "2"},
		wantLabels:      opLabels,
		wantAnnotations: map[string]string{"lb": "nlb", "b": "2", ServiceAnnotationsAnnotation: "b,lb"},
	}, {
		name:            "the spec cannot set the record",
		desired:         map[string]string{"lb": "nlb", ServiceAnnotationsAnnotation: "theirs"},
		annots:          map[string]string{"theirs": "y"},
		wantLabels:      opLabels,
		wantAnnotations: map[string]string{"lb": "nlb", "theirs": "y", ServiceAnnotationsAnnotation: "lb"},
	}}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			svc := &corev1.Service{}
			svc.Labels, svc.Annotations = copyMap(tc.labels), copyMap(tc.annots)
			desired := &corev1.Service{}
			desired.Labels, desired.Annotations = copyMap(opLabels), tc.desired
			mergeServiceMetadata(svc, desired)
			if !reflect.DeepEqual(svc.Labels, tc.wantLabels) {
				t.Errorf("labels %v, want %v", svc.Labels, tc.wantLabels)
			}
			// No annotations is the same whether the map is nil or empty.
			if (len(svc.Annotations) != 0 || len(tc.wantAnnotations) != 0) && !reflect.DeepEqual(svc.Annotations, tc.wantAnnotations) {
				t.Errorf("annotations %v, want %v", svc.Annotations, tc.wantAnnotations)
			}
			// A second pass changes nothing: the Service is not rewritten.
			again := svc.DeepCopy()
			mergeServiceMetadata(again, desired)
			if !reflect.DeepEqual(again.ObjectMeta, svc.ObjectMeta) {
				t.Errorf("a second pass changed the Service: %v, then %v", svc.ObjectMeta, again.ObjectMeta)
			}
		})
	}
}

// The spec's annotations map is the cluster's own: the merge only reads it.
func TestMergeServiceMetadataLeavesTheSpecAlone(t *testing.T) {
	t.Parallel()
	c := testCluster("demo")
	c.Spec.Services.Master.Annotations = map[string]string{"lb": "nlb"}
	svc := &corev1.Service{}
	mergeServiceMetadata(svc, desiredMasterService(c, nil))
	svc.Annotations["theirs"] = "y"
	if want := map[string]string{"lb": "nlb"}; !reflect.DeepEqual(c.Spec.Services.Master.Annotations, want) {
		t.Fatalf("spec annotations %v, want %v", c.Spec.Services.Master.Annotations, want)
	}
}

func copyMap(m map[string]string) map[string]string {
	if m == nil {
		return nil
	}
	out := make(map[string]string, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}
