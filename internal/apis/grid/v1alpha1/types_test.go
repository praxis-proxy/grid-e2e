package v1alpha1

import (
	"encoding/json"
	"reflect"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/utils/ptr"
)

func TestSchemeRegistration(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	for _, object := range []runtime.Object{
		&GridNetwork{}, &GridNetworkList{}, &GridSite{}, &GridSiteList{},
		&InferenceProvider{}, &InferenceProviderList{},
	} {
		kind := reflect.TypeOf(object).Elem().Name()
		t.Run(kind, func(t *testing.T) {
			gvk := GroupVersion.WithKind(kind)
			created, err := scheme.New(gvk)
			if err != nil {
				t.Fatal(err)
			}
			if reflect.TypeOf(created) != reflect.TypeOf(object) {
				t.Fatalf("registered %T, want %T", created, object)
			}
			wire := []byte(`{"apiVersion":"grid.praxis-proxy.io/v1alpha1","kind":"` + kind + `"}`)
			decoded, _, err := serializer.NewCodecFactory(scheme).UniversalDeserializer().Decode(wire, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			if reflect.TypeOf(decoded) != reflect.TypeOf(object) {
				t.Fatalf("decoded %T, want %T", decoded, object)
			}
		})
	}
}

func TestDeepCopyIsIndependent(t *testing.T) {
	original := &GridNetworkList{Items: []GridNetwork{{
		ObjectMeta: metav1.ObjectMeta{Name: "test", Labels: map[string]string{"owner": "test"}},
		Spec: GridNetworkSpec{GatewayRefs: ptr.To([]GatewayRefs{{
			Name: "gateway", Namespace: "test", ConsumerConfig: &ConsumerConfig{
				Enabled: ptr.To(true), ClusterEndpoints: ptr.To([]ClusterEndpoints{{
					Cluster: "provider", Address: "provider.test.svc:8080", Transport: &Transport{Mode: "plaintext"},
				}}),
			},
		}})},
	}}}
	copied := original.DeepCopyObject().(*GridNetworkList)
	copied.Items[0].Labels["owner"] = "changed"
	ref := &(*copied.Items[0].Spec.GatewayRefs)[0]
	*ref.ConsumerConfig.Enabled = false
	(*ref.ConsumerConfig.ClusterEndpoints)[0].Transport.Mode = "tls"
	if original.Items[0].Labels["owner"] != "test" {
		t.Fatal("metadata map is shared")
	}
	source := (*original.Items[0].Spec.GatewayRefs)[0].ConsumerConfig
	if !*source.Enabled || (*source.ClusterEndpoints)[0].Transport.Mode != "plaintext" {
		t.Fatal("nested spec pointers/slices are shared")
	}
}

func TestOptionalZeroValuesArePreserved(t *testing.T) {
	for _, enabled := range []*bool{nil, ptr.To(false), ptr.To(true)} {
		config := ConsumerConfig{Enabled: enabled, ListenerPort: ptr.To(0)}
		wire, err := json.Marshal(config)
		if err != nil {
			t.Fatal(err)
		}
		var decoded ConsumerConfig
		if err := json.Unmarshal(wire, &decoded); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(config, decoded) {
			t.Fatalf("round trip lost optional values: %s", wire)
		}
	}
}
