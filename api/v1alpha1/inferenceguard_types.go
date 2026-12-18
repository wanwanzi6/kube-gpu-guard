/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// EDIT THIS FILE!  THIS IS SCAFFOLDING FOR YOU TO OWN!
// NOTE: json tags are required.  Any new fields you add must have json tags for the fields to be serialized.

// InferenceGuardSpec 定义用户期望的守护策略（Spec）
type InferenceGuardSpec struct {
	// INSERT ADDITIONAL SPEC FIELDS - desired state of cluster
	// Important: Run "make" to regenerate code after modifying this file
	// The following markers will use OpenAPI v3 schema to validate the value
	// More info: https://book.kubebuilder.io/reference/markers/crd-validation.html

	// Selector 用于匹配需要守护的推理服务 Pod（例如 app: llama-infer）
	Selector map[string]string `json:"selector"`

	// IsolatedLabelKey 当检测到 Pod 异常时，修改哪个 Label 将其从 Service Endpoints 中摘除
	// +kubebuilder:default="traffic.ai.infra.io/enabled"
	IsolatedLabelKey string `json:"isolatedLabelKey,omitempty"`

	// MaxRestartFailures 允许的单 Pod 连续探针/重启异常阈值，超过则触发无损摘除并重建
	// +kubebuilder:default=2
	MaxRestartFailures int32 `json:"maxRestartFailures,omitempty"`

	// CircuitBreakerRatio 防雪崩熔断比例（百分比，如 30 表示超过 30% 副本异常时暂停自动重启，防止雪崩）
	// +kubebuilder:default=30
	CircuitBreakerRatio int32 `json:"circuitBreakerRatio,omitempty"`
}

// InferenceGuardStatus 定义控制器观测到的实际运行状态（Status）
type InferenceGuardStatus struct {
	// INSERT ADDITIONAL STATUS FIELD - define observed state of cluster
	// Important: Run "make" to regenerate code after modifying this file

	// For Kubernetes API conventions, see:
	// https://github.com/kubernetes/community/blob/master/contributors/devel/sig-architecture/api-conventions.md#typical-status-properties

	// conditions represent the current state of the InferenceGuard resource.
	// Each condition has a unique type and reflects the status of a specific aspect of the resource.
	//
	// Standard condition types include:
	// - "Available": the resource is fully functional
	// - "Progressing": the resource is being created or updated
	// - "Degraded": the resource failed to reach or maintain its desired state

	// TotalPods 当前匹配到的总副本数
	TotalPods int32 `json:"totalPods"`

	// HealthyPods 当前健康可接流量的副本数
	HealthyPods int32 `json:"healthyPods"`

	// IsolatedPods 当前已被无损摘除流量、等待自愈的异常 Pod 列表
	// +optional
	IsolatedPods []string `json:"isolatedPods,omitempty"`

	// CircuitBreakerOpen 是否处于防雪崩熔断挂起状态
	CircuitBreakerOpen bool `json:"circuitBreakerOpen"`

	// LastHealTime 最近一次执行自愈动作的时间
	// +optional
	LastHealTime *metav1.Time `json:"lastHealTime,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status

// InferenceGuard is the Schema for the inferenceguards API
type InferenceGuard struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of InferenceGuard
	// +required
	Spec InferenceGuardSpec `json:"spec"`

	// status defines the observed state of InferenceGuard
	// +optional
	Status InferenceGuardStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// InferenceGuardList contains a list of InferenceGuard
type InferenceGuardList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []InferenceGuard `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &InferenceGuard{}, &InferenceGuardList{})
		return nil
	})
}
