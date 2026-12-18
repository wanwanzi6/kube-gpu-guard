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

package controller

import (
	"context"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	guardv1alpha1 "github.com/wanwanzi6/kube-gpu-guard/api/v1alpha1"
)

var (
	// 累计无损自愈重建 Pod 次数
	healingTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "kube_gpu_guard_healing_total",
			Help: "Total number of inference pods healed after traffic isolation",
		},
		[]string{"namespace", "guard"},
	)

	// 防雪崩熔断状态（1 = 熔断开启，0 = 正常）
	circuitBreakerState = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "kube_gpu_guard_circuit_breaker_open",
			Help: "Whether the circuit breaker is currently open (1 for open, 0 for closed)",
		},
		[]string{"namespace", "guard"},
	)

	// 当前处于流量隔离状态的异常 Pod 数量
	isolatedPodsGauge = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "kube_gpu_guard_isolated_pods",
			Help: "Current number of isolated unhealthy inference pods",
		},
		[]string{"namespace", "guard"},
	)
)

func init() {
	// 将自定义指标注册到 controller-runtime 全局 Prometheus 注册表
	metrics.Registry.MustRegister(healingTotal, circuitBreakerState, isolatedPodsGauge)
}

// InferenceGuardReconciler reconciles a InferenceGuard object
type InferenceGuardReconciler struct {
	client.Client
	Scheme   *runtime.Scheme
	Recorder record.EventRecorder
}

// +kubebuilder:rbac:groups=guard.ai.infra.io,resources=inferenceguards,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=guard.ai.infra.io,resources=inferenceguards/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=guard.ai.infra.io,resources=inferenceguards/finalizers,verbs=update

// Reconcile is part of the main kubernetes reconciliation loop which aims to
// move the current state of the cluster closer to the desired state.
// TODO(user): Modify the Reconcile function to compare the state specified by
// the InferenceGuard object against the actual cluster state, and then
// perform operations to make the cluster state reflect the state specified by
// the user.
//
// For more details, check Reconcile and its Result here:
// - https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.25.0/pkg/reconcile
func (r *InferenceGuardReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)

	// 1. 从本地 Informer 缓存获取 InferenceGuard 实例
	var guard guardv1alpha1.InferenceGuard
	if err := r.Get(ctx, req.NamespacedName, &guard); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}

	// 2. 根据 Selector 列出当前命名空间下所有匹配的 Pod
	var podList corev1.PodList
	listOpts := []client.ListOption{
		client.InNamespace(req.Namespace),
		client.MatchingLabels(guard.Spec.Selector),
	}
	if err := r.List(ctx, &podList, listOpts...); err != nil {
		logger.Error(err, "无法列出目标 Pod")
		return ctrl.Result{}, err
	}

	totalPods := int32(len(podList.Items))
	if totalPods == 0 {
		return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
	}

	var healthyCount int32
	var unhealthyPods []*corev1.Pod

	// 3. 巡检每个 Pod 的健康状态（重点检查重启次数与 Ready 状态）
	for i := range podList.Items {
		pod := &podList.Items[i]
		if pod.DeletionTimestamp != nil {
			continue // 正在销毁中的 Pod 跳过
		}

		if isPodUnhealthy(pod, guard.Spec.MaxRestartFailures) {
			unhealthyPods = append(unhealthyPods, pod)
		} else {
			healthyCount++
		}
	}

	// 4. 防雪崩熔断判断：如果异常比例超过阈值（如 30%），挂起自愈动作
	unhealthyRatio := (int32(len(unhealthyPods)) * 100) / totalPods
	circuitOpen := unhealthyRatio > guard.Spec.CircuitBreakerRatio && len(unhealthyPods) > 1

	var isolatedNames []string
	var lastHealTime *metav1.Time

	if circuitOpen {
		logger.Info("触发防雪崩熔断！异常副本比例过高，暂停自动重建",
			"unhealthyRatio", unhealthyRatio,
			"threshold", guard.Spec.CircuitBreakerRatio)

		// 仅在状态刚从 false 切换为 true 时记录 Warning Event，避免重复刷屏
		if !guard.Status.CircuitBreakerOpen && r.Recorder != nil {
			r.Recorder.Eventf(&guard, corev1.EventTypeWarning, "CircuitBreakerTriggered",
				"Unhealthy pod ratio %d%% exceeded threshold %d%%; auto-healing suspended",
				unhealthyRatio, guard.Spec.CircuitBreakerRatio)
		}

		for _, p := range unhealthyPods {
			isolatedNames = append(isolatedNames, p.Name)
		}
	} else {
		// 如果之前处于熔断状态，现在已恢复，记录一条恢复事件
		if guard.Status.CircuitBreakerOpen && r.Recorder != nil {
			r.Recorder.Event(&guard, corev1.EventTypeNormal, "CircuitBreakerRecovered",
				"Unhealthy pod ratio returned within safe threshold; auto-healing resumed")
		}

		// 5. 执行两阶段无损自愈：先摘除流量 Label -> 再安全删除触发 Deployment 重建
		labelKey := guard.Spec.IsolatedLabelKey
		if labelKey == "" {
			labelKey = "traffic.ai.infra.io/enabled"
		}

		for _, pod := range unhealthyPods {
			isolatedNames = append(isolatedNames, pod.Name)

			// 必须使用 DeepCopy 避免污染 Informer 本地缓存
			podCopy := pod.DeepCopy()
			if podCopy.Labels == nil {
				podCopy.Labels = make(map[string]string)
			}

			// 阶段 A：如果流量标签还未摘除，先摘标签让 Service Endpoints 停止转发请求
			if val, exists := podCopy.Labels[labelKey]; !exists || val != "false" {
				podCopy.Labels[labelKey] = "false"
				if err := r.Update(ctx, podCopy); err != nil {
					logger.Error(err, "摘除异常 Pod 流量标签失败", "pod", pod.Name)
					return ctrl.Result{}, err
				}
				if r.Recorder != nil {
					r.Recorder.Eventf(&guard, corev1.EventTypeNormal, "TrafficIsolated",
						"Removed traffic label from unhealthy pod %s; draining before deletion", pod.Name)
				}
				logger.Info("已无损摘除异常 Pod 流量，等待优雅排空后重建", "pod", pod.Name)
				// 留出 3 秒排空窗口后再进入下一轮重建
				return ctrl.Result{RequeueAfter: 3 * time.Second}, nil
			}

			// 阶段 B：流量已摘除，安全删除异常 Pod（由上层 Deployment 自动拉起新副本）
			if err := r.Delete(ctx, podCopy); err != nil && !apierrors.IsNotFound(err) {
				logger.Error(err, "删除异常 Pod 失败", "pod", pod.Name)
				return ctrl.Result{}, err
			}
			now := metav1.Now()
			lastHealTime = &now
			healingTotal.WithLabelValues(req.Namespace, req.Name).Inc()
			if r.Recorder != nil {
				r.Recorder.Eventf(&guard, corev1.EventTypeNormal, "PodHealed",
					"Deleted isolated pod %s to trigger clean replica recreation", pod.Name)
			}
			logger.Info("已完成异常 Pod 清理重建", "pod", pod.Name)
		}
	}

	// 更新实时 Prometheus Gauge 指标
	if circuitOpen {
		circuitBreakerState.WithLabelValues(req.Namespace, req.Name).Set(1)
	} else {
		circuitBreakerState.WithLabelValues(req.Namespace, req.Name).Set(0)
	}
	isolatedPodsGauge.WithLabelValues(req.Namespace, req.Name).Set(float64(len(isolatedNames)))

	// 6. 回写 Status 子资源（同样先 DeepCopy）
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var latest guardv1alpha1.InferenceGuard
		if err := r.Get(ctx, req.NamespacedName, &latest); err != nil {
			return err
		}
		latest.Status.TotalPods = totalPods
		latest.Status.HealthyPods = healthyCount
		latest.Status.IsolatedPods = isolatedNames
		latest.Status.CircuitBreakerOpen = circuitOpen
		if lastHealTime != nil {
			latest.Status.LastHealTime = lastHealTime
		}
		return r.Status().Update(ctx, &latest)
	})
	if err != nil {
		logger.Error(err, "更新 InferenceGuard Status 失败")
		return ctrl.Result{}, err
	}

	return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
}

// isPodUnhealthy 判断 Pod 是否处于崩溃循环、探针失败或重启超限状态
func isPodUnhealthy(pod *corev1.Pod, maxRestarts int32) bool {
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.RestartCount >= maxRestarts {
			return true
		}
		if cs.State.Waiting != nil && (cs.State.Waiting.Reason == "CrashLoopBackOff" || cs.State.Waiting.Reason == "imagePullBackOff") {
			return true
		}
	}
	return false
}

// SetupWithManager 注册控制器并配置对 Pod 变化的跨资源监听
func (r *InferenceGuardReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&guardv1alpha1.InferenceGuard{}).
		Watches(
			&corev1.Pod{},
			handler.EnqueueRequestsFromMapFunc(r.findGuardsForPod),
		).
		Complete(r)
}

func (r *InferenceGuardReconciler) findGuardsForPod(ctx context.Context, pod client.Object) []reconcile.Request {
	var guardList guardv1alpha1.InferenceGuardList
	if err := r.List(ctx, &guardList, client.InNamespace(pod.GetNamespace())); err != nil {
		return nil
	}

	var requests []reconcile.Request
	podLabels := labels.Set(pod.GetLabels())
	for _, g := range guardList.Items {
		selector := labels.SelectorFromSet(g.Spec.Selector)
		if selector.Matches(podLabels) {
			requests = append(requests, reconcile.Request{
				NamespacedName: types.NamespacedName{
					Name:      g.Name,
					Namespace: g.Namespace,
				},
			})
		}
	}
	return requests
}
