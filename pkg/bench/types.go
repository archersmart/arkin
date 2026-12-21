package bench

import (
	"maps"
	"reflect"

	"github.com/archersmart/arkin/pkg/types"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	openapicommon "k8s.io/kube-openapi/pkg/common"
	"k8s.io/kube-openapi/pkg/validation/spec"
)

const (
	// ClusterKindCount matches Archer's 4 cluster-scoped Resource Kinds.
	ClusterKindCount = 4
	// NamespacedKindCount matches Archer's 50 namespaced Resource Kinds.
	NamespacedKindCount = 50
	// TotalKindCount is the total number of synthetic Resource Kinds (54).
	TotalKindCount = ClusterKindCount + NamespacedKindCount
)

// BenchGroupVersion is the Kubernetes API group/version for the 54-CRD benchmark suite.
var BenchGroupVersion = schema.GroupVersion{Group: "bench.arkin.io", Version: "v1"}

// BenchSpec models a realistic Archer-shaped Resource specification payload.
type BenchSpec struct {
	WorkspaceUID string            `json:"workspaceUID,omitempty"`
	Category     string            `json:"category,omitempty"`
	Payload      string            `json:"payload,omitempty"`
	Revision     int64             `json:"revision,omitempty"`
	Tags         map[string]string `json:"tags,omitempty"`
}

// DeepCopyInto copies BenchSpec fields into out.
func (s *BenchSpec) DeepCopyInto(out *BenchSpec) {
	*out = *s
	if s.Tags != nil {
		out.Tags = maps.Clone(s.Tags)
	}
}

// BenchStatus models a realistic Resource /status subresource payload.
type BenchStatus struct {
	Phase              string `json:"phase,omitempty"`
	ObservedGeneration int64  `json:"observedGeneration,omitempty"`
	Message            string `json:"message,omitempty"`
}

// BenchResource is implemented by all 54 synthetic Resource types.
type BenchResource interface {
	types.Object
	GetBenchSpec() *BenchSpec
	GetBenchStatus() *BenchStatus
}

// KindDescriptor describes one synthetic Resource Kind in the 54-CRD profile.
type KindDescriptor struct {
	Kind          string
	Resource      string
	ClusterScoped bool
	Indexed       bool
	NewObject     func() BenchResource
	NewList       func() types.ObjectList
}

type clusterScopedMarker struct{}

func (clusterScopedMarker) NamespaceScoped() bool { return false }

type namespaceScopedMarker struct{}

func (namespaceScopedMarker) NamespaceScoped() bool { return true }

var indexedFieldNames = []string{"spec.workspaceUID", "spec.category"}

func benchSpecHasField(field string) bool {
	return field == "spec.workspaceUID" || field == "spec.category"
}

func benchSpecGetField(s BenchSpec, field string) string {
	switch field {
	case "spec.workspaceUID":
		return s.WorkspaceUID
	case "spec.category":
		return s.Category
	default:
		return ""
	}
}

type ClusterKind01 struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              BenchSpec   `json:"spec,omitempty"`
	Status            BenchStatus `json:"status,omitempty"`
	clusterScopedMarker
}

func (in *ClusterKind01) GetBenchSpec() *BenchSpec     { return &in.Spec }
func (in *ClusterKind01) GetBenchStatus() *BenchStatus { return &in.Status }

func (in *ClusterKind01) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
	return &out
}

type ClusterKind01List struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []ClusterKind01 `json:"items"`
}

func (in *ClusterKind01List) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]ClusterKind01, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopyObject().(*ClusterKind01)
		}
	}
	return &out
}

type ClusterKind02 struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              BenchSpec   `json:"spec,omitempty"`
	Status            BenchStatus `json:"status,omitempty"`
	clusterScopedMarker
}

func (in *ClusterKind02) GetBenchSpec() *BenchSpec     { return &in.Spec }
func (in *ClusterKind02) GetBenchStatus() *BenchStatus { return &in.Status }

func (in *ClusterKind02) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
	return &out
}

type ClusterKind02List struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []ClusterKind02 `json:"items"`
}

func (in *ClusterKind02List) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]ClusterKind02, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopyObject().(*ClusterKind02)
		}
	}
	return &out
}

type ClusterKind03 struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              BenchSpec   `json:"spec,omitempty"`
	Status            BenchStatus `json:"status,omitempty"`
	clusterScopedMarker
}

func (in *ClusterKind03) GetBenchSpec() *BenchSpec     { return &in.Spec }
func (in *ClusterKind03) GetBenchStatus() *BenchStatus { return &in.Status }

func (in *ClusterKind03) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
	return &out
}

type ClusterKind03List struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []ClusterKind03 `json:"items"`
}

func (in *ClusterKind03List) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]ClusterKind03, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopyObject().(*ClusterKind03)
		}
	}
	return &out
}

type ClusterKind04 struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              BenchSpec   `json:"spec,omitempty"`
	Status            BenchStatus `json:"status,omitempty"`
	clusterScopedMarker
}

func (in *ClusterKind04) GetBenchSpec() *BenchSpec     { return &in.Spec }
func (in *ClusterKind04) GetBenchStatus() *BenchStatus { return &in.Status }

func (in *ClusterKind04) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
	return &out
}

type ClusterKind04List struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []ClusterKind04 `json:"items"`
}

func (in *ClusterKind04List) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]ClusterKind04, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopyObject().(*ClusterKind04)
		}
	}
	return &out
}

type NamespacedKind01 struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              BenchSpec   `json:"spec,omitempty"`
	Status            BenchStatus `json:"status,omitempty"`
	namespaceScopedMarker
}

func (in *NamespacedKind01) GetBenchSpec() *BenchSpec     { return &in.Spec }
func (in *NamespacedKind01) GetBenchStatus() *BenchStatus { return &in.Status }

func (in *NamespacedKind01) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
	return &out
}

func (*NamespacedKind01) FieldNames() []string       { return indexedFieldNames }
func (*NamespacedKind01) IndexFields() []string      { return indexedFieldNames }
func (*NamespacedKind01) Has(field string) bool      { return benchSpecHasField(field) }
func (in *NamespacedKind01) Get(field string) string { return benchSpecGetField(in.Spec, field) }

type NamespacedKind01List struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NamespacedKind01 `json:"items"`
}

func (in *NamespacedKind01List) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]NamespacedKind01, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopyObject().(*NamespacedKind01)
		}
	}
	return &out
}

type NamespacedKind02 struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              BenchSpec   `json:"spec,omitempty"`
	Status            BenchStatus `json:"status,omitempty"`
	namespaceScopedMarker
}

func (in *NamespacedKind02) GetBenchSpec() *BenchSpec     { return &in.Spec }
func (in *NamespacedKind02) GetBenchStatus() *BenchStatus { return &in.Status }

func (in *NamespacedKind02) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
	return &out
}

func (*NamespacedKind02) FieldNames() []string       { return indexedFieldNames }
func (*NamespacedKind02) IndexFields() []string      { return indexedFieldNames }
func (*NamespacedKind02) Has(field string) bool      { return benchSpecHasField(field) }
func (in *NamespacedKind02) Get(field string) string { return benchSpecGetField(in.Spec, field) }

type NamespacedKind02List struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NamespacedKind02 `json:"items"`
}

func (in *NamespacedKind02List) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]NamespacedKind02, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopyObject().(*NamespacedKind02)
		}
	}
	return &out
}

type NamespacedKind03 struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              BenchSpec   `json:"spec,omitempty"`
	Status            BenchStatus `json:"status,omitempty"`
	namespaceScopedMarker
}

func (in *NamespacedKind03) GetBenchSpec() *BenchSpec     { return &in.Spec }
func (in *NamespacedKind03) GetBenchStatus() *BenchStatus { return &in.Status }

func (in *NamespacedKind03) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
	return &out
}

func (*NamespacedKind03) FieldNames() []string       { return indexedFieldNames }
func (*NamespacedKind03) IndexFields() []string      { return indexedFieldNames }
func (*NamespacedKind03) Has(field string) bool      { return benchSpecHasField(field) }
func (in *NamespacedKind03) Get(field string) string { return benchSpecGetField(in.Spec, field) }

type NamespacedKind03List struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NamespacedKind03 `json:"items"`
}

func (in *NamespacedKind03List) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]NamespacedKind03, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopyObject().(*NamespacedKind03)
		}
	}
	return &out
}

type NamespacedKind04 struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              BenchSpec   `json:"spec,omitempty"`
	Status            BenchStatus `json:"status,omitempty"`
	namespaceScopedMarker
}

func (in *NamespacedKind04) GetBenchSpec() *BenchSpec     { return &in.Spec }
func (in *NamespacedKind04) GetBenchStatus() *BenchStatus { return &in.Status }

func (in *NamespacedKind04) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
	return &out
}

func (*NamespacedKind04) FieldNames() []string       { return indexedFieldNames }
func (*NamespacedKind04) IndexFields() []string      { return indexedFieldNames }
func (*NamespacedKind04) Has(field string) bool      { return benchSpecHasField(field) }
func (in *NamespacedKind04) Get(field string) string { return benchSpecGetField(in.Spec, field) }

type NamespacedKind04List struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NamespacedKind04 `json:"items"`
}

func (in *NamespacedKind04List) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]NamespacedKind04, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopyObject().(*NamespacedKind04)
		}
	}
	return &out
}

type NamespacedKind05 struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              BenchSpec   `json:"spec,omitempty"`
	Status            BenchStatus `json:"status,omitempty"`
	namespaceScopedMarker
}

func (in *NamespacedKind05) GetBenchSpec() *BenchSpec     { return &in.Spec }
func (in *NamespacedKind05) GetBenchStatus() *BenchStatus { return &in.Status }

func (in *NamespacedKind05) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
	return &out
}

func (*NamespacedKind05) FieldNames() []string       { return indexedFieldNames }
func (*NamespacedKind05) IndexFields() []string      { return indexedFieldNames }
func (*NamespacedKind05) Has(field string) bool      { return benchSpecHasField(field) }
func (in *NamespacedKind05) Get(field string) string { return benchSpecGetField(in.Spec, field) }

type NamespacedKind05List struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NamespacedKind05 `json:"items"`
}

func (in *NamespacedKind05List) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]NamespacedKind05, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopyObject().(*NamespacedKind05)
		}
	}
	return &out
}

type NamespacedKind06 struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              BenchSpec   `json:"spec,omitempty"`
	Status            BenchStatus `json:"status,omitempty"`
	namespaceScopedMarker
}

func (in *NamespacedKind06) GetBenchSpec() *BenchSpec     { return &in.Spec }
func (in *NamespacedKind06) GetBenchStatus() *BenchStatus { return &in.Status }

func (in *NamespacedKind06) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
	return &out
}

type NamespacedKind06List struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NamespacedKind06 `json:"items"`
}

func (in *NamespacedKind06List) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]NamespacedKind06, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopyObject().(*NamespacedKind06)
		}
	}
	return &out
}

type NamespacedKind07 struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              BenchSpec   `json:"spec,omitempty"`
	Status            BenchStatus `json:"status,omitempty"`
	namespaceScopedMarker
}

func (in *NamespacedKind07) GetBenchSpec() *BenchSpec     { return &in.Spec }
func (in *NamespacedKind07) GetBenchStatus() *BenchStatus { return &in.Status }

func (in *NamespacedKind07) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
	return &out
}

type NamespacedKind07List struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NamespacedKind07 `json:"items"`
}

func (in *NamespacedKind07List) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]NamespacedKind07, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopyObject().(*NamespacedKind07)
		}
	}
	return &out
}

type NamespacedKind08 struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              BenchSpec   `json:"spec,omitempty"`
	Status            BenchStatus `json:"status,omitempty"`
	namespaceScopedMarker
}

func (in *NamespacedKind08) GetBenchSpec() *BenchSpec     { return &in.Spec }
func (in *NamespacedKind08) GetBenchStatus() *BenchStatus { return &in.Status }

func (in *NamespacedKind08) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
	return &out
}

type NamespacedKind08List struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NamespacedKind08 `json:"items"`
}

func (in *NamespacedKind08List) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]NamespacedKind08, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopyObject().(*NamespacedKind08)
		}
	}
	return &out
}

type NamespacedKind09 struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              BenchSpec   `json:"spec,omitempty"`
	Status            BenchStatus `json:"status,omitempty"`
	namespaceScopedMarker
}

func (in *NamespacedKind09) GetBenchSpec() *BenchSpec     { return &in.Spec }
func (in *NamespacedKind09) GetBenchStatus() *BenchStatus { return &in.Status }

func (in *NamespacedKind09) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
	return &out
}

type NamespacedKind09List struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NamespacedKind09 `json:"items"`
}

func (in *NamespacedKind09List) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]NamespacedKind09, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopyObject().(*NamespacedKind09)
		}
	}
	return &out
}

type NamespacedKind10 struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              BenchSpec   `json:"spec,omitempty"`
	Status            BenchStatus `json:"status,omitempty"`
	namespaceScopedMarker
}

func (in *NamespacedKind10) GetBenchSpec() *BenchSpec     { return &in.Spec }
func (in *NamespacedKind10) GetBenchStatus() *BenchStatus { return &in.Status }

func (in *NamespacedKind10) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
	return &out
}

type NamespacedKind10List struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NamespacedKind10 `json:"items"`
}

func (in *NamespacedKind10List) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]NamespacedKind10, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopyObject().(*NamespacedKind10)
		}
	}
	return &out
}

type NamespacedKind11 struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              BenchSpec   `json:"spec,omitempty"`
	Status            BenchStatus `json:"status,omitempty"`
	namespaceScopedMarker
}

func (in *NamespacedKind11) GetBenchSpec() *BenchSpec     { return &in.Spec }
func (in *NamespacedKind11) GetBenchStatus() *BenchStatus { return &in.Status }

func (in *NamespacedKind11) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
	return &out
}

type NamespacedKind11List struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NamespacedKind11 `json:"items"`
}

func (in *NamespacedKind11List) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]NamespacedKind11, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopyObject().(*NamespacedKind11)
		}
	}
	return &out
}

type NamespacedKind12 struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              BenchSpec   `json:"spec,omitempty"`
	Status            BenchStatus `json:"status,omitempty"`
	namespaceScopedMarker
}

func (in *NamespacedKind12) GetBenchSpec() *BenchSpec     { return &in.Spec }
func (in *NamespacedKind12) GetBenchStatus() *BenchStatus { return &in.Status }

func (in *NamespacedKind12) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
	return &out
}

type NamespacedKind12List struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NamespacedKind12 `json:"items"`
}

func (in *NamespacedKind12List) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]NamespacedKind12, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopyObject().(*NamespacedKind12)
		}
	}
	return &out
}

type NamespacedKind13 struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              BenchSpec   `json:"spec,omitempty"`
	Status            BenchStatus `json:"status,omitempty"`
	namespaceScopedMarker
}

func (in *NamespacedKind13) GetBenchSpec() *BenchSpec     { return &in.Spec }
func (in *NamespacedKind13) GetBenchStatus() *BenchStatus { return &in.Status }

func (in *NamespacedKind13) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
	return &out
}

type NamespacedKind13List struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NamespacedKind13 `json:"items"`
}

func (in *NamespacedKind13List) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]NamespacedKind13, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopyObject().(*NamespacedKind13)
		}
	}
	return &out
}

type NamespacedKind14 struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              BenchSpec   `json:"spec,omitempty"`
	Status            BenchStatus `json:"status,omitempty"`
	namespaceScopedMarker
}

func (in *NamespacedKind14) GetBenchSpec() *BenchSpec     { return &in.Spec }
func (in *NamespacedKind14) GetBenchStatus() *BenchStatus { return &in.Status }

func (in *NamespacedKind14) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
	return &out
}

type NamespacedKind14List struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NamespacedKind14 `json:"items"`
}

func (in *NamespacedKind14List) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]NamespacedKind14, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopyObject().(*NamespacedKind14)
		}
	}
	return &out
}

type NamespacedKind15 struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              BenchSpec   `json:"spec,omitempty"`
	Status            BenchStatus `json:"status,omitempty"`
	namespaceScopedMarker
}

func (in *NamespacedKind15) GetBenchSpec() *BenchSpec     { return &in.Spec }
func (in *NamespacedKind15) GetBenchStatus() *BenchStatus { return &in.Status }

func (in *NamespacedKind15) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
	return &out
}

type NamespacedKind15List struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NamespacedKind15 `json:"items"`
}

func (in *NamespacedKind15List) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]NamespacedKind15, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopyObject().(*NamespacedKind15)
		}
	}
	return &out
}

type NamespacedKind16 struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              BenchSpec   `json:"spec,omitempty"`
	Status            BenchStatus `json:"status,omitempty"`
	namespaceScopedMarker
}

func (in *NamespacedKind16) GetBenchSpec() *BenchSpec     { return &in.Spec }
func (in *NamespacedKind16) GetBenchStatus() *BenchStatus { return &in.Status }

func (in *NamespacedKind16) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
	return &out
}

type NamespacedKind16List struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NamespacedKind16 `json:"items"`
}

func (in *NamespacedKind16List) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]NamespacedKind16, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopyObject().(*NamespacedKind16)
		}
	}
	return &out
}

type NamespacedKind17 struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              BenchSpec   `json:"spec,omitempty"`
	Status            BenchStatus `json:"status,omitempty"`
	namespaceScopedMarker
}

func (in *NamespacedKind17) GetBenchSpec() *BenchSpec     { return &in.Spec }
func (in *NamespacedKind17) GetBenchStatus() *BenchStatus { return &in.Status }

func (in *NamespacedKind17) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
	return &out
}

type NamespacedKind17List struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NamespacedKind17 `json:"items"`
}

func (in *NamespacedKind17List) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]NamespacedKind17, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopyObject().(*NamespacedKind17)
		}
	}
	return &out
}

type NamespacedKind18 struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              BenchSpec   `json:"spec,omitempty"`
	Status            BenchStatus `json:"status,omitempty"`
	namespaceScopedMarker
}

func (in *NamespacedKind18) GetBenchSpec() *BenchSpec     { return &in.Spec }
func (in *NamespacedKind18) GetBenchStatus() *BenchStatus { return &in.Status }

func (in *NamespacedKind18) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
	return &out
}

type NamespacedKind18List struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NamespacedKind18 `json:"items"`
}

func (in *NamespacedKind18List) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]NamespacedKind18, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopyObject().(*NamespacedKind18)
		}
	}
	return &out
}

type NamespacedKind19 struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              BenchSpec   `json:"spec,omitempty"`
	Status            BenchStatus `json:"status,omitempty"`
	namespaceScopedMarker
}

func (in *NamespacedKind19) GetBenchSpec() *BenchSpec     { return &in.Spec }
func (in *NamespacedKind19) GetBenchStatus() *BenchStatus { return &in.Status }

func (in *NamespacedKind19) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
	return &out
}

type NamespacedKind19List struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NamespacedKind19 `json:"items"`
}

func (in *NamespacedKind19List) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]NamespacedKind19, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopyObject().(*NamespacedKind19)
		}
	}
	return &out
}

type NamespacedKind20 struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              BenchSpec   `json:"spec,omitempty"`
	Status            BenchStatus `json:"status,omitempty"`
	namespaceScopedMarker
}

func (in *NamespacedKind20) GetBenchSpec() *BenchSpec     { return &in.Spec }
func (in *NamespacedKind20) GetBenchStatus() *BenchStatus { return &in.Status }

func (in *NamespacedKind20) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
	return &out
}

type NamespacedKind20List struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NamespacedKind20 `json:"items"`
}

func (in *NamespacedKind20List) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]NamespacedKind20, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopyObject().(*NamespacedKind20)
		}
	}
	return &out
}

type NamespacedKind21 struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              BenchSpec   `json:"spec,omitempty"`
	Status            BenchStatus `json:"status,omitempty"`
	namespaceScopedMarker
}

func (in *NamespacedKind21) GetBenchSpec() *BenchSpec     { return &in.Spec }
func (in *NamespacedKind21) GetBenchStatus() *BenchStatus { return &in.Status }

func (in *NamespacedKind21) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
	return &out
}

type NamespacedKind21List struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NamespacedKind21 `json:"items"`
}

func (in *NamespacedKind21List) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]NamespacedKind21, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopyObject().(*NamespacedKind21)
		}
	}
	return &out
}

type NamespacedKind22 struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              BenchSpec   `json:"spec,omitempty"`
	Status            BenchStatus `json:"status,omitempty"`
	namespaceScopedMarker
}

func (in *NamespacedKind22) GetBenchSpec() *BenchSpec     { return &in.Spec }
func (in *NamespacedKind22) GetBenchStatus() *BenchStatus { return &in.Status }

func (in *NamespacedKind22) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
	return &out
}

type NamespacedKind22List struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NamespacedKind22 `json:"items"`
}

func (in *NamespacedKind22List) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]NamespacedKind22, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopyObject().(*NamespacedKind22)
		}
	}
	return &out
}

type NamespacedKind23 struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              BenchSpec   `json:"spec,omitempty"`
	Status            BenchStatus `json:"status,omitempty"`
	namespaceScopedMarker
}

func (in *NamespacedKind23) GetBenchSpec() *BenchSpec     { return &in.Spec }
func (in *NamespacedKind23) GetBenchStatus() *BenchStatus { return &in.Status }

func (in *NamespacedKind23) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
	return &out
}

type NamespacedKind23List struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NamespacedKind23 `json:"items"`
}

func (in *NamespacedKind23List) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]NamespacedKind23, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopyObject().(*NamespacedKind23)
		}
	}
	return &out
}

type NamespacedKind24 struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              BenchSpec   `json:"spec,omitempty"`
	Status            BenchStatus `json:"status,omitempty"`
	namespaceScopedMarker
}

func (in *NamespacedKind24) GetBenchSpec() *BenchSpec     { return &in.Spec }
func (in *NamespacedKind24) GetBenchStatus() *BenchStatus { return &in.Status }

func (in *NamespacedKind24) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
	return &out
}

type NamespacedKind24List struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NamespacedKind24 `json:"items"`
}

func (in *NamespacedKind24List) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]NamespacedKind24, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopyObject().(*NamespacedKind24)
		}
	}
	return &out
}

type NamespacedKind25 struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              BenchSpec   `json:"spec,omitempty"`
	Status            BenchStatus `json:"status,omitempty"`
	namespaceScopedMarker
}

func (in *NamespacedKind25) GetBenchSpec() *BenchSpec     { return &in.Spec }
func (in *NamespacedKind25) GetBenchStatus() *BenchStatus { return &in.Status }

func (in *NamespacedKind25) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
	return &out
}

type NamespacedKind25List struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NamespacedKind25 `json:"items"`
}

func (in *NamespacedKind25List) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]NamespacedKind25, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopyObject().(*NamespacedKind25)
		}
	}
	return &out
}

type NamespacedKind26 struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              BenchSpec   `json:"spec,omitempty"`
	Status            BenchStatus `json:"status,omitempty"`
	namespaceScopedMarker
}

func (in *NamespacedKind26) GetBenchSpec() *BenchSpec     { return &in.Spec }
func (in *NamespacedKind26) GetBenchStatus() *BenchStatus { return &in.Status }

func (in *NamespacedKind26) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
	return &out
}

type NamespacedKind26List struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NamespacedKind26 `json:"items"`
}

func (in *NamespacedKind26List) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]NamespacedKind26, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopyObject().(*NamespacedKind26)
		}
	}
	return &out
}

type NamespacedKind27 struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              BenchSpec   `json:"spec,omitempty"`
	Status            BenchStatus `json:"status,omitempty"`
	namespaceScopedMarker
}

func (in *NamespacedKind27) GetBenchSpec() *BenchSpec     { return &in.Spec }
func (in *NamespacedKind27) GetBenchStatus() *BenchStatus { return &in.Status }

func (in *NamespacedKind27) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
	return &out
}

type NamespacedKind27List struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NamespacedKind27 `json:"items"`
}

func (in *NamespacedKind27List) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]NamespacedKind27, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopyObject().(*NamespacedKind27)
		}
	}
	return &out
}

type NamespacedKind28 struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              BenchSpec   `json:"spec,omitempty"`
	Status            BenchStatus `json:"status,omitempty"`
	namespaceScopedMarker
}

func (in *NamespacedKind28) GetBenchSpec() *BenchSpec     { return &in.Spec }
func (in *NamespacedKind28) GetBenchStatus() *BenchStatus { return &in.Status }

func (in *NamespacedKind28) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
	return &out
}

type NamespacedKind28List struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NamespacedKind28 `json:"items"`
}

func (in *NamespacedKind28List) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]NamespacedKind28, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopyObject().(*NamespacedKind28)
		}
	}
	return &out
}

type NamespacedKind29 struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              BenchSpec   `json:"spec,omitempty"`
	Status            BenchStatus `json:"status,omitempty"`
	namespaceScopedMarker
}

func (in *NamespacedKind29) GetBenchSpec() *BenchSpec     { return &in.Spec }
func (in *NamespacedKind29) GetBenchStatus() *BenchStatus { return &in.Status }

func (in *NamespacedKind29) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
	return &out
}

type NamespacedKind29List struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NamespacedKind29 `json:"items"`
}

func (in *NamespacedKind29List) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]NamespacedKind29, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopyObject().(*NamespacedKind29)
		}
	}
	return &out
}

type NamespacedKind30 struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              BenchSpec   `json:"spec,omitempty"`
	Status            BenchStatus `json:"status,omitempty"`
	namespaceScopedMarker
}

func (in *NamespacedKind30) GetBenchSpec() *BenchSpec     { return &in.Spec }
func (in *NamespacedKind30) GetBenchStatus() *BenchStatus { return &in.Status }

func (in *NamespacedKind30) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
	return &out
}

type NamespacedKind30List struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NamespacedKind30 `json:"items"`
}

func (in *NamespacedKind30List) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]NamespacedKind30, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopyObject().(*NamespacedKind30)
		}
	}
	return &out
}

type NamespacedKind31 struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              BenchSpec   `json:"spec,omitempty"`
	Status            BenchStatus `json:"status,omitempty"`
	namespaceScopedMarker
}

func (in *NamespacedKind31) GetBenchSpec() *BenchSpec     { return &in.Spec }
func (in *NamespacedKind31) GetBenchStatus() *BenchStatus { return &in.Status }

func (in *NamespacedKind31) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
	return &out
}

type NamespacedKind31List struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NamespacedKind31 `json:"items"`
}

func (in *NamespacedKind31List) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]NamespacedKind31, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopyObject().(*NamespacedKind31)
		}
	}
	return &out
}

type NamespacedKind32 struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              BenchSpec   `json:"spec,omitempty"`
	Status            BenchStatus `json:"status,omitempty"`
	namespaceScopedMarker
}

func (in *NamespacedKind32) GetBenchSpec() *BenchSpec     { return &in.Spec }
func (in *NamespacedKind32) GetBenchStatus() *BenchStatus { return &in.Status }

func (in *NamespacedKind32) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
	return &out
}

type NamespacedKind32List struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NamespacedKind32 `json:"items"`
}

func (in *NamespacedKind32List) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]NamespacedKind32, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopyObject().(*NamespacedKind32)
		}
	}
	return &out
}

type NamespacedKind33 struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              BenchSpec   `json:"spec,omitempty"`
	Status            BenchStatus `json:"status,omitempty"`
	namespaceScopedMarker
}

func (in *NamespacedKind33) GetBenchSpec() *BenchSpec     { return &in.Spec }
func (in *NamespacedKind33) GetBenchStatus() *BenchStatus { return &in.Status }

func (in *NamespacedKind33) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
	return &out
}

type NamespacedKind33List struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NamespacedKind33 `json:"items"`
}

func (in *NamespacedKind33List) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]NamespacedKind33, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopyObject().(*NamespacedKind33)
		}
	}
	return &out
}

type NamespacedKind34 struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              BenchSpec   `json:"spec,omitempty"`
	Status            BenchStatus `json:"status,omitempty"`
	namespaceScopedMarker
}

func (in *NamespacedKind34) GetBenchSpec() *BenchSpec     { return &in.Spec }
func (in *NamespacedKind34) GetBenchStatus() *BenchStatus { return &in.Status }

func (in *NamespacedKind34) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
	return &out
}

type NamespacedKind34List struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NamespacedKind34 `json:"items"`
}

func (in *NamespacedKind34List) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]NamespacedKind34, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopyObject().(*NamespacedKind34)
		}
	}
	return &out
}

type NamespacedKind35 struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              BenchSpec   `json:"spec,omitempty"`
	Status            BenchStatus `json:"status,omitempty"`
	namespaceScopedMarker
}

func (in *NamespacedKind35) GetBenchSpec() *BenchSpec     { return &in.Spec }
func (in *NamespacedKind35) GetBenchStatus() *BenchStatus { return &in.Status }

func (in *NamespacedKind35) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
	return &out
}

type NamespacedKind35List struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NamespacedKind35 `json:"items"`
}

func (in *NamespacedKind35List) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]NamespacedKind35, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopyObject().(*NamespacedKind35)
		}
	}
	return &out
}

type NamespacedKind36 struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              BenchSpec   `json:"spec,omitempty"`
	Status            BenchStatus `json:"status,omitempty"`
	namespaceScopedMarker
}

func (in *NamespacedKind36) GetBenchSpec() *BenchSpec     { return &in.Spec }
func (in *NamespacedKind36) GetBenchStatus() *BenchStatus { return &in.Status }

func (in *NamespacedKind36) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
	return &out
}

type NamespacedKind36List struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NamespacedKind36 `json:"items"`
}

func (in *NamespacedKind36List) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]NamespacedKind36, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopyObject().(*NamespacedKind36)
		}
	}
	return &out
}

type NamespacedKind37 struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              BenchSpec   `json:"spec,omitempty"`
	Status            BenchStatus `json:"status,omitempty"`
	namespaceScopedMarker
}

func (in *NamespacedKind37) GetBenchSpec() *BenchSpec     { return &in.Spec }
func (in *NamespacedKind37) GetBenchStatus() *BenchStatus { return &in.Status }

func (in *NamespacedKind37) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
	return &out
}

type NamespacedKind37List struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NamespacedKind37 `json:"items"`
}

func (in *NamespacedKind37List) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]NamespacedKind37, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopyObject().(*NamespacedKind37)
		}
	}
	return &out
}

type NamespacedKind38 struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              BenchSpec   `json:"spec,omitempty"`
	Status            BenchStatus `json:"status,omitempty"`
	namespaceScopedMarker
}

func (in *NamespacedKind38) GetBenchSpec() *BenchSpec     { return &in.Spec }
func (in *NamespacedKind38) GetBenchStatus() *BenchStatus { return &in.Status }

func (in *NamespacedKind38) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
	return &out
}

type NamespacedKind38List struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NamespacedKind38 `json:"items"`
}

func (in *NamespacedKind38List) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]NamespacedKind38, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopyObject().(*NamespacedKind38)
		}
	}
	return &out
}

type NamespacedKind39 struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              BenchSpec   `json:"spec,omitempty"`
	Status            BenchStatus `json:"status,omitempty"`
	namespaceScopedMarker
}

func (in *NamespacedKind39) GetBenchSpec() *BenchSpec     { return &in.Spec }
func (in *NamespacedKind39) GetBenchStatus() *BenchStatus { return &in.Status }

func (in *NamespacedKind39) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
	return &out
}

type NamespacedKind39List struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NamespacedKind39 `json:"items"`
}

func (in *NamespacedKind39List) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]NamespacedKind39, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopyObject().(*NamespacedKind39)
		}
	}
	return &out
}

type NamespacedKind40 struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              BenchSpec   `json:"spec,omitempty"`
	Status            BenchStatus `json:"status,omitempty"`
	namespaceScopedMarker
}

func (in *NamespacedKind40) GetBenchSpec() *BenchSpec     { return &in.Spec }
func (in *NamespacedKind40) GetBenchStatus() *BenchStatus { return &in.Status }

func (in *NamespacedKind40) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
	return &out
}

type NamespacedKind40List struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NamespacedKind40 `json:"items"`
}

func (in *NamespacedKind40List) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]NamespacedKind40, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopyObject().(*NamespacedKind40)
		}
	}
	return &out
}

type NamespacedKind41 struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              BenchSpec   `json:"spec,omitempty"`
	Status            BenchStatus `json:"status,omitempty"`
	namespaceScopedMarker
}

func (in *NamespacedKind41) GetBenchSpec() *BenchSpec     { return &in.Spec }
func (in *NamespacedKind41) GetBenchStatus() *BenchStatus { return &in.Status }

func (in *NamespacedKind41) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
	return &out
}

type NamespacedKind41List struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NamespacedKind41 `json:"items"`
}

func (in *NamespacedKind41List) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]NamespacedKind41, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopyObject().(*NamespacedKind41)
		}
	}
	return &out
}

type NamespacedKind42 struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              BenchSpec   `json:"spec,omitempty"`
	Status            BenchStatus `json:"status,omitempty"`
	namespaceScopedMarker
}

func (in *NamespacedKind42) GetBenchSpec() *BenchSpec     { return &in.Spec }
func (in *NamespacedKind42) GetBenchStatus() *BenchStatus { return &in.Status }

func (in *NamespacedKind42) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
	return &out
}

type NamespacedKind42List struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NamespacedKind42 `json:"items"`
}

func (in *NamespacedKind42List) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]NamespacedKind42, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopyObject().(*NamespacedKind42)
		}
	}
	return &out
}

type NamespacedKind43 struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              BenchSpec   `json:"spec,omitempty"`
	Status            BenchStatus `json:"status,omitempty"`
	namespaceScopedMarker
}

func (in *NamespacedKind43) GetBenchSpec() *BenchSpec     { return &in.Spec }
func (in *NamespacedKind43) GetBenchStatus() *BenchStatus { return &in.Status }

func (in *NamespacedKind43) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
	return &out
}

type NamespacedKind43List struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NamespacedKind43 `json:"items"`
}

func (in *NamespacedKind43List) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]NamespacedKind43, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopyObject().(*NamespacedKind43)
		}
	}
	return &out
}

type NamespacedKind44 struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              BenchSpec   `json:"spec,omitempty"`
	Status            BenchStatus `json:"status,omitempty"`
	namespaceScopedMarker
}

func (in *NamespacedKind44) GetBenchSpec() *BenchSpec     { return &in.Spec }
func (in *NamespacedKind44) GetBenchStatus() *BenchStatus { return &in.Status }

func (in *NamespacedKind44) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
	return &out
}

type NamespacedKind44List struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NamespacedKind44 `json:"items"`
}

func (in *NamespacedKind44List) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]NamespacedKind44, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopyObject().(*NamespacedKind44)
		}
	}
	return &out
}

type NamespacedKind45 struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              BenchSpec   `json:"spec,omitempty"`
	Status            BenchStatus `json:"status,omitempty"`
	namespaceScopedMarker
}

func (in *NamespacedKind45) GetBenchSpec() *BenchSpec     { return &in.Spec }
func (in *NamespacedKind45) GetBenchStatus() *BenchStatus { return &in.Status }

func (in *NamespacedKind45) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
	return &out
}

type NamespacedKind45List struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NamespacedKind45 `json:"items"`
}

func (in *NamespacedKind45List) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]NamespacedKind45, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopyObject().(*NamespacedKind45)
		}
	}
	return &out
}

type NamespacedKind46 struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              BenchSpec   `json:"spec,omitempty"`
	Status            BenchStatus `json:"status,omitempty"`
	namespaceScopedMarker
}

func (in *NamespacedKind46) GetBenchSpec() *BenchSpec     { return &in.Spec }
func (in *NamespacedKind46) GetBenchStatus() *BenchStatus { return &in.Status }

func (in *NamespacedKind46) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
	return &out
}

type NamespacedKind46List struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NamespacedKind46 `json:"items"`
}

func (in *NamespacedKind46List) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]NamespacedKind46, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopyObject().(*NamespacedKind46)
		}
	}
	return &out
}

type NamespacedKind47 struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              BenchSpec   `json:"spec,omitempty"`
	Status            BenchStatus `json:"status,omitempty"`
	namespaceScopedMarker
}

func (in *NamespacedKind47) GetBenchSpec() *BenchSpec     { return &in.Spec }
func (in *NamespacedKind47) GetBenchStatus() *BenchStatus { return &in.Status }

func (in *NamespacedKind47) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
	return &out
}

type NamespacedKind47List struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NamespacedKind47 `json:"items"`
}

func (in *NamespacedKind47List) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]NamespacedKind47, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopyObject().(*NamespacedKind47)
		}
	}
	return &out
}

type NamespacedKind48 struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              BenchSpec   `json:"spec,omitempty"`
	Status            BenchStatus `json:"status,omitempty"`
	namespaceScopedMarker
}

func (in *NamespacedKind48) GetBenchSpec() *BenchSpec     { return &in.Spec }
func (in *NamespacedKind48) GetBenchStatus() *BenchStatus { return &in.Status }

func (in *NamespacedKind48) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
	return &out
}

type NamespacedKind48List struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NamespacedKind48 `json:"items"`
}

func (in *NamespacedKind48List) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]NamespacedKind48, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopyObject().(*NamespacedKind48)
		}
	}
	return &out
}

type NamespacedKind49 struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              BenchSpec   `json:"spec,omitempty"`
	Status            BenchStatus `json:"status,omitempty"`
	namespaceScopedMarker
}

func (in *NamespacedKind49) GetBenchSpec() *BenchSpec     { return &in.Spec }
func (in *NamespacedKind49) GetBenchStatus() *BenchStatus { return &in.Status }

func (in *NamespacedKind49) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
	return &out
}

type NamespacedKind49List struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NamespacedKind49 `json:"items"`
}

func (in *NamespacedKind49List) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]NamespacedKind49, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopyObject().(*NamespacedKind49)
		}
	}
	return &out
}

type NamespacedKind50 struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              BenchSpec   `json:"spec,omitempty"`
	Status            BenchStatus `json:"status,omitempty"`
	namespaceScopedMarker
}

func (in *NamespacedKind50) GetBenchSpec() *BenchSpec     { return &in.Spec }
func (in *NamespacedKind50) GetBenchStatus() *BenchStatus { return &in.Status }

func (in *NamespacedKind50) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
	return &out
}

type NamespacedKind50List struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NamespacedKind50 `json:"items"`
}

func (in *NamespacedKind50List) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]NamespacedKind50, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopyObject().(*NamespacedKind50)
		}
	}
	return &out
}

var allKinds = []KindDescriptor{
	{
		Kind:          "ClusterKind01",
		Resource:      "clusterkind01s",
		ClusterScoped: true,
		Indexed:       false,
		NewObject:     func() BenchResource { return &ClusterKind01{} },
		NewList:       func() types.ObjectList { return &ClusterKind01List{} },
	},
	{
		Kind:          "ClusterKind02",
		Resource:      "clusterkind02s",
		ClusterScoped: true,
		Indexed:       false,
		NewObject:     func() BenchResource { return &ClusterKind02{} },
		NewList:       func() types.ObjectList { return &ClusterKind02List{} },
	},
	{
		Kind:          "ClusterKind03",
		Resource:      "clusterkind03s",
		ClusterScoped: true,
		Indexed:       false,
		NewObject:     func() BenchResource { return &ClusterKind03{} },
		NewList:       func() types.ObjectList { return &ClusterKind03List{} },
	},
	{
		Kind:          "ClusterKind04",
		Resource:      "clusterkind04s",
		ClusterScoped: true,
		Indexed:       false,
		NewObject:     func() BenchResource { return &ClusterKind04{} },
		NewList:       func() types.ObjectList { return &ClusterKind04List{} },
	},
	{
		Kind:          "NamespacedKind01",
		Resource:      "namespacedkind01s",
		ClusterScoped: false,
		Indexed:       true,
		NewObject:     func() BenchResource { return &NamespacedKind01{} },
		NewList:       func() types.ObjectList { return &NamespacedKind01List{} },
	},
	{
		Kind:          "NamespacedKind02",
		Resource:      "namespacedkind02s",
		ClusterScoped: false,
		Indexed:       true,
		NewObject:     func() BenchResource { return &NamespacedKind02{} },
		NewList:       func() types.ObjectList { return &NamespacedKind02List{} },
	},
	{
		Kind:          "NamespacedKind03",
		Resource:      "namespacedkind03s",
		ClusterScoped: false,
		Indexed:       true,
		NewObject:     func() BenchResource { return &NamespacedKind03{} },
		NewList:       func() types.ObjectList { return &NamespacedKind03List{} },
	},
	{
		Kind:          "NamespacedKind04",
		Resource:      "namespacedkind04s",
		ClusterScoped: false,
		Indexed:       true,
		NewObject:     func() BenchResource { return &NamespacedKind04{} },
		NewList:       func() types.ObjectList { return &NamespacedKind04List{} },
	},
	{
		Kind:          "NamespacedKind05",
		Resource:      "namespacedkind05s",
		ClusterScoped: false,
		Indexed:       true,
		NewObject:     func() BenchResource { return &NamespacedKind05{} },
		NewList:       func() types.ObjectList { return &NamespacedKind05List{} },
	},
	{
		Kind:          "NamespacedKind06",
		Resource:      "namespacedkind06s",
		ClusterScoped: false,
		Indexed:       false,
		NewObject:     func() BenchResource { return &NamespacedKind06{} },
		NewList:       func() types.ObjectList { return &NamespacedKind06List{} },
	},
	{
		Kind:          "NamespacedKind07",
		Resource:      "namespacedkind07s",
		ClusterScoped: false,
		Indexed:       false,
		NewObject:     func() BenchResource { return &NamespacedKind07{} },
		NewList:       func() types.ObjectList { return &NamespacedKind07List{} },
	},
	{
		Kind:          "NamespacedKind08",
		Resource:      "namespacedkind08s",
		ClusterScoped: false,
		Indexed:       false,
		NewObject:     func() BenchResource { return &NamespacedKind08{} },
		NewList:       func() types.ObjectList { return &NamespacedKind08List{} },
	},
	{
		Kind:          "NamespacedKind09",
		Resource:      "namespacedkind09s",
		ClusterScoped: false,
		Indexed:       false,
		NewObject:     func() BenchResource { return &NamespacedKind09{} },
		NewList:       func() types.ObjectList { return &NamespacedKind09List{} },
	},
	{
		Kind:          "NamespacedKind10",
		Resource:      "namespacedkind10s",
		ClusterScoped: false,
		Indexed:       false,
		NewObject:     func() BenchResource { return &NamespacedKind10{} },
		NewList:       func() types.ObjectList { return &NamespacedKind10List{} },
	},
	{
		Kind:          "NamespacedKind11",
		Resource:      "namespacedkind11s",
		ClusterScoped: false,
		Indexed:       false,
		NewObject:     func() BenchResource { return &NamespacedKind11{} },
		NewList:       func() types.ObjectList { return &NamespacedKind11List{} },
	},
	{
		Kind:          "NamespacedKind12",
		Resource:      "namespacedkind12s",
		ClusterScoped: false,
		Indexed:       false,
		NewObject:     func() BenchResource { return &NamespacedKind12{} },
		NewList:       func() types.ObjectList { return &NamespacedKind12List{} },
	},
	{
		Kind:          "NamespacedKind13",
		Resource:      "namespacedkind13s",
		ClusterScoped: false,
		Indexed:       false,
		NewObject:     func() BenchResource { return &NamespacedKind13{} },
		NewList:       func() types.ObjectList { return &NamespacedKind13List{} },
	},
	{
		Kind:          "NamespacedKind14",
		Resource:      "namespacedkind14s",
		ClusterScoped: false,
		Indexed:       false,
		NewObject:     func() BenchResource { return &NamespacedKind14{} },
		NewList:       func() types.ObjectList { return &NamespacedKind14List{} },
	},
	{
		Kind:          "NamespacedKind15",
		Resource:      "namespacedkind15s",
		ClusterScoped: false,
		Indexed:       false,
		NewObject:     func() BenchResource { return &NamespacedKind15{} },
		NewList:       func() types.ObjectList { return &NamespacedKind15List{} },
	},
	{
		Kind:          "NamespacedKind16",
		Resource:      "namespacedkind16s",
		ClusterScoped: false,
		Indexed:       false,
		NewObject:     func() BenchResource { return &NamespacedKind16{} },
		NewList:       func() types.ObjectList { return &NamespacedKind16List{} },
	},
	{
		Kind:          "NamespacedKind17",
		Resource:      "namespacedkind17s",
		ClusterScoped: false,
		Indexed:       false,
		NewObject:     func() BenchResource { return &NamespacedKind17{} },
		NewList:       func() types.ObjectList { return &NamespacedKind17List{} },
	},
	{
		Kind:          "NamespacedKind18",
		Resource:      "namespacedkind18s",
		ClusterScoped: false,
		Indexed:       false,
		NewObject:     func() BenchResource { return &NamespacedKind18{} },
		NewList:       func() types.ObjectList { return &NamespacedKind18List{} },
	},
	{
		Kind:          "NamespacedKind19",
		Resource:      "namespacedkind19s",
		ClusterScoped: false,
		Indexed:       false,
		NewObject:     func() BenchResource { return &NamespacedKind19{} },
		NewList:       func() types.ObjectList { return &NamespacedKind19List{} },
	},
	{
		Kind:          "NamespacedKind20",
		Resource:      "namespacedkind20s",
		ClusterScoped: false,
		Indexed:       false,
		NewObject:     func() BenchResource { return &NamespacedKind20{} },
		NewList:       func() types.ObjectList { return &NamespacedKind20List{} },
	},
	{
		Kind:          "NamespacedKind21",
		Resource:      "namespacedkind21s",
		ClusterScoped: false,
		Indexed:       false,
		NewObject:     func() BenchResource { return &NamespacedKind21{} },
		NewList:       func() types.ObjectList { return &NamespacedKind21List{} },
	},
	{
		Kind:          "NamespacedKind22",
		Resource:      "namespacedkind22s",
		ClusterScoped: false,
		Indexed:       false,
		NewObject:     func() BenchResource { return &NamespacedKind22{} },
		NewList:       func() types.ObjectList { return &NamespacedKind22List{} },
	},
	{
		Kind:          "NamespacedKind23",
		Resource:      "namespacedkind23s",
		ClusterScoped: false,
		Indexed:       false,
		NewObject:     func() BenchResource { return &NamespacedKind23{} },
		NewList:       func() types.ObjectList { return &NamespacedKind23List{} },
	},
	{
		Kind:          "NamespacedKind24",
		Resource:      "namespacedkind24s",
		ClusterScoped: false,
		Indexed:       false,
		NewObject:     func() BenchResource { return &NamespacedKind24{} },
		NewList:       func() types.ObjectList { return &NamespacedKind24List{} },
	},
	{
		Kind:          "NamespacedKind25",
		Resource:      "namespacedkind25s",
		ClusterScoped: false,
		Indexed:       false,
		NewObject:     func() BenchResource { return &NamespacedKind25{} },
		NewList:       func() types.ObjectList { return &NamespacedKind25List{} },
	},
	{
		Kind:          "NamespacedKind26",
		Resource:      "namespacedkind26s",
		ClusterScoped: false,
		Indexed:       false,
		NewObject:     func() BenchResource { return &NamespacedKind26{} },
		NewList:       func() types.ObjectList { return &NamespacedKind26List{} },
	},
	{
		Kind:          "NamespacedKind27",
		Resource:      "namespacedkind27s",
		ClusterScoped: false,
		Indexed:       false,
		NewObject:     func() BenchResource { return &NamespacedKind27{} },
		NewList:       func() types.ObjectList { return &NamespacedKind27List{} },
	},
	{
		Kind:          "NamespacedKind28",
		Resource:      "namespacedkind28s",
		ClusterScoped: false,
		Indexed:       false,
		NewObject:     func() BenchResource { return &NamespacedKind28{} },
		NewList:       func() types.ObjectList { return &NamespacedKind28List{} },
	},
	{
		Kind:          "NamespacedKind29",
		Resource:      "namespacedkind29s",
		ClusterScoped: false,
		Indexed:       false,
		NewObject:     func() BenchResource { return &NamespacedKind29{} },
		NewList:       func() types.ObjectList { return &NamespacedKind29List{} },
	},
	{
		Kind:          "NamespacedKind30",
		Resource:      "namespacedkind30s",
		ClusterScoped: false,
		Indexed:       false,
		NewObject:     func() BenchResource { return &NamespacedKind30{} },
		NewList:       func() types.ObjectList { return &NamespacedKind30List{} },
	},
	{
		Kind:          "NamespacedKind31",
		Resource:      "namespacedkind31s",
		ClusterScoped: false,
		Indexed:       false,
		NewObject:     func() BenchResource { return &NamespacedKind31{} },
		NewList:       func() types.ObjectList { return &NamespacedKind31List{} },
	},
	{
		Kind:          "NamespacedKind32",
		Resource:      "namespacedkind32s",
		ClusterScoped: false,
		Indexed:       false,
		NewObject:     func() BenchResource { return &NamespacedKind32{} },
		NewList:       func() types.ObjectList { return &NamespacedKind32List{} },
	},
	{
		Kind:          "NamespacedKind33",
		Resource:      "namespacedkind33s",
		ClusterScoped: false,
		Indexed:       false,
		NewObject:     func() BenchResource { return &NamespacedKind33{} },
		NewList:       func() types.ObjectList { return &NamespacedKind33List{} },
	},
	{
		Kind:          "NamespacedKind34",
		Resource:      "namespacedkind34s",
		ClusterScoped: false,
		Indexed:       false,
		NewObject:     func() BenchResource { return &NamespacedKind34{} },
		NewList:       func() types.ObjectList { return &NamespacedKind34List{} },
	},
	{
		Kind:          "NamespacedKind35",
		Resource:      "namespacedkind35s",
		ClusterScoped: false,
		Indexed:       false,
		NewObject:     func() BenchResource { return &NamespacedKind35{} },
		NewList:       func() types.ObjectList { return &NamespacedKind35List{} },
	},
	{
		Kind:          "NamespacedKind36",
		Resource:      "namespacedkind36s",
		ClusterScoped: false,
		Indexed:       false,
		NewObject:     func() BenchResource { return &NamespacedKind36{} },
		NewList:       func() types.ObjectList { return &NamespacedKind36List{} },
	},
	{
		Kind:          "NamespacedKind37",
		Resource:      "namespacedkind37s",
		ClusterScoped: false,
		Indexed:       false,
		NewObject:     func() BenchResource { return &NamespacedKind37{} },
		NewList:       func() types.ObjectList { return &NamespacedKind37List{} },
	},
	{
		Kind:          "NamespacedKind38",
		Resource:      "namespacedkind38s",
		ClusterScoped: false,
		Indexed:       false,
		NewObject:     func() BenchResource { return &NamespacedKind38{} },
		NewList:       func() types.ObjectList { return &NamespacedKind38List{} },
	},
	{
		Kind:          "NamespacedKind39",
		Resource:      "namespacedkind39s",
		ClusterScoped: false,
		Indexed:       false,
		NewObject:     func() BenchResource { return &NamespacedKind39{} },
		NewList:       func() types.ObjectList { return &NamespacedKind39List{} },
	},
	{
		Kind:          "NamespacedKind40",
		Resource:      "namespacedkind40s",
		ClusterScoped: false,
		Indexed:       false,
		NewObject:     func() BenchResource { return &NamespacedKind40{} },
		NewList:       func() types.ObjectList { return &NamespacedKind40List{} },
	},
	{
		Kind:          "NamespacedKind41",
		Resource:      "namespacedkind41s",
		ClusterScoped: false,
		Indexed:       false,
		NewObject:     func() BenchResource { return &NamespacedKind41{} },
		NewList:       func() types.ObjectList { return &NamespacedKind41List{} },
	},
	{
		Kind:          "NamespacedKind42",
		Resource:      "namespacedkind42s",
		ClusterScoped: false,
		Indexed:       false,
		NewObject:     func() BenchResource { return &NamespacedKind42{} },
		NewList:       func() types.ObjectList { return &NamespacedKind42List{} },
	},
	{
		Kind:          "NamespacedKind43",
		Resource:      "namespacedkind43s",
		ClusterScoped: false,
		Indexed:       false,
		NewObject:     func() BenchResource { return &NamespacedKind43{} },
		NewList:       func() types.ObjectList { return &NamespacedKind43List{} },
	},
	{
		Kind:          "NamespacedKind44",
		Resource:      "namespacedkind44s",
		ClusterScoped: false,
		Indexed:       false,
		NewObject:     func() BenchResource { return &NamespacedKind44{} },
		NewList:       func() types.ObjectList { return &NamespacedKind44List{} },
	},
	{
		Kind:          "NamespacedKind45",
		Resource:      "namespacedkind45s",
		ClusterScoped: false,
		Indexed:       false,
		NewObject:     func() BenchResource { return &NamespacedKind45{} },
		NewList:       func() types.ObjectList { return &NamespacedKind45List{} },
	},
	{
		Kind:          "NamespacedKind46",
		Resource:      "namespacedkind46s",
		ClusterScoped: false,
		Indexed:       false,
		NewObject:     func() BenchResource { return &NamespacedKind46{} },
		NewList:       func() types.ObjectList { return &NamespacedKind46List{} },
	},
	{
		Kind:          "NamespacedKind47",
		Resource:      "namespacedkind47s",
		ClusterScoped: false,
		Indexed:       false,
		NewObject:     func() BenchResource { return &NamespacedKind47{} },
		NewList:       func() types.ObjectList { return &NamespacedKind47List{} },
	},
	{
		Kind:          "NamespacedKind48",
		Resource:      "namespacedkind48s",
		ClusterScoped: false,
		Indexed:       false,
		NewObject:     func() BenchResource { return &NamespacedKind48{} },
		NewList:       func() types.ObjectList { return &NamespacedKind48List{} },
	},
	{
		Kind:          "NamespacedKind49",
		Resource:      "namespacedkind49s",
		ClusterScoped: false,
		Indexed:       false,
		NewObject:     func() BenchResource { return &NamespacedKind49{} },
		NewList:       func() types.ObjectList { return &NamespacedKind49List{} },
	},
	{
		Kind:          "NamespacedKind50",
		Resource:      "namespacedkind50s",
		ClusterScoped: false,
		Indexed:       false,
		NewObject:     func() BenchResource { return &NamespacedKind50{} },
		NewList:       func() types.ObjectList { return &NamespacedKind50List{} },
	},
}

// AllKinds returns all 54 synthetic Resource Kinds (4 cluster-scoped + 50 namespaced).
func AllKinds() []KindDescriptor {
	out := make([]KindDescriptor, len(allKinds))
	copy(out, allKinds)
	return out
}

// AddToScheme registers all 54 synthetic Resource Kinds and Lists onto s.
func AddToScheme(s *runtime.Scheme) error {
	objs := make([]runtime.Object, 0, len(allKinds)*2)
	for _, kd := range allKinds {
		objs = append(objs, kd.NewObject(), kd.NewList())
	}
	s.AddKnownTypes(BenchGroupVersion, objs...)
	metav1.AddToGroupVersion(s, BenchGroupVersion)
	metav1.AddToGroupVersion(s, schema.GroupVersion{Version: "v1"})
	return nil
}

// NewScheme builds a fresh runtime.Scheme containing all 54 synthetic Resource Kinds.
func NewScheme() *runtime.Scheme {
	s := runtime.NewScheme()
	if err := AddToScheme(s); err != nil {
		panic(err)
	}
	return s
}

// NewRESTMapper returns a static RESTMapper covering all 54 synthetic Kinds so
// clients avoid repeated discovery round-trips during tight benchmarks.
func NewRESTMapper() *meta.DefaultRESTMapper {
	mapper := meta.NewDefaultRESTMapper([]schema.GroupVersion{BenchGroupVersion})
	for _, kd := range allKinds {
		scope := meta.RESTScopeNamespace
		if kd.ClusterScoped {
			scope = meta.RESTScopeRoot
		}
		gvk := BenchGroupVersion.WithKind(kd.Kind)
		gvrPlural := BenchGroupVersion.WithResource(kd.Resource)
		gvrSingular := BenchGroupVersion.WithResource(kd.Resource[:len(kd.Resource)-1])
		mapper.AddSpecific(gvk, gvrPlural, gvrSingular, scope)
	}
	return mapper
}

// OpenAPIDefinitions returns minimal OpenAPI definitions for k8s meta types and
// all 54 synthetic Resource and List types.
func OpenAPIDefinitions(_ openapicommon.ReferenceCallback) map[string]openapicommon.OpenAPIDefinition {
	empty := openapicommon.OpenAPIDefinition{
		Schema: spec.Schema{SchemaProps: spec.SchemaProps{Type: []string{"object"}}},
	}
	defs := map[string]openapicommon.OpenAPIDefinition{
		"io.k8s.apimachinery.pkg.version.Info":                       empty,
		"io.k8s.apimachinery.pkg.apis.meta.v1.APIGroup":              empty,
		"io.k8s.apimachinery.pkg.apis.meta.v1.APIGroupList":          empty,
		"io.k8s.apimachinery.pkg.apis.meta.v1.APIResourceList":       empty,
		"io.k8s.apimachinery.pkg.apis.meta.v1.APIVersions":           empty,
		"io.k8s.apimachinery.pkg.apis.meta.v1.Status":                empty,
		"io.k8s.apimachinery.pkg.apis.meta.v1.WatchEvent":            empty,
		"io.k8s.apimachinery.pkg.apis.meta.v1.DeleteOptions":         empty,
		"io.k8s.apimachinery.pkg.apis.meta.v1.ObjectMeta":            empty,
		"io.k8s.apimachinery.pkg.apis.meta.v1.ListMeta":              empty,
		"io.k8s.apimachinery.pkg.apis.meta.v1.Patch":                 empty,
		"io.k8s.apimachinery.pkg.apis.meta.v1.Table":                 empty,
		"io.k8s.apimachinery.pkg.apis.meta.v1.PartialObjectMetadata": empty,
		"k8s.io/apimachinery/pkg/version.Info":                       empty,
		"k8s.io/apimachinery/pkg/apis/meta/v1.APIGroup":              empty,
		"k8s.io/apimachinery/pkg/apis/meta/v1.APIGroupList":          empty,
		"k8s.io/apimachinery/pkg/apis/meta/v1.APIResourceList":       empty,
		"k8s.io/apimachinery/pkg/apis/meta/v1.APIVersions":           empty,
		"k8s.io/apimachinery/pkg/apis/meta/v1.Status":                empty,
		"k8s.io/apimachinery/pkg/apis/meta/v1.WatchEvent":            empty,
		"k8s.io/apimachinery/pkg/apis/meta/v1.DeleteOptions":         empty,
		"k8s.io/apimachinery/pkg/apis/meta/v1.ObjectMeta":            empty,
		"k8s.io/apimachinery/pkg/apis/meta/v1.ListMeta":              empty,
		"k8s.io/apimachinery/pkg/apis/meta/v1.Patch":                 empty,
		"k8s.io/apimachinery/pkg/apis/meta/v1.Table":                 empty,
		"k8s.io/apimachinery/pkg/apis/meta/v1.PartialObjectMetadata": empty,
	}

	registerType := func(obj any) {
		t := reflect.TypeOf(obj).Elem()
		defs[t.PkgPath()+"."+t.Name()] = empty
	}
	registerType(&BenchSpec{})
	registerType(&BenchStatus{})
	for _, kd := range allKinds {
		registerType(kd.NewObject())
		registerType(kd.NewList())
	}
	return defs
}
