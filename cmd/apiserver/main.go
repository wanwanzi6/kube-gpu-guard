package main

import (
	"context"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	guardv1alpha1 "github.com/wanwanzi6/kube-gpu-guard/api/v1alpha1"
)

var scheme = runtime.NewScheme()

func init() {
	// 将 K8s 原生核心资源与自定义 InferenceGuard CRD 注册进全局 Scheme
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(guardv1alpha1.AddToScheme(scheme))

}

func main() {
	// 加载本地 ~/.kube/config 或集群内 InCluster ServiceAccount 配置
	cfg := ctrl.GetConfigOrDie()
	k8sClient, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		panic("初始化 Kubernetes Client 失败: " + err.Error())
	}

	r := gin.Default()
	v1 := r.Group("/api/v1")

	// 1. 集群节点资源水位大盘
	v1.GET("/cluster/nodes", func(c *gin.Context) {
		ctx, cancel := context.WithTimeout(c.Request.Context(), 5*time.Second)
		defer cancel()

		var nodeList corev1.NodeList
		if err := k8sClient.List(ctx, &nodeList); err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}

		type NodeSummary struct {
			Name        string `json:"name"`
			Ready       bool   `json:"ready"`
			CPUCapacity string `json:"cpuCapacity"`
			MemCapacity string `json:"memCapacity"`
			GPUCapacity string `json:"gpuCapacity"`
			OSImage     string `json:"osImage"`
		}

		var nodes []NodeSummary
		for _, n := range nodeList.Items {
			isReady := false
			for _, cond := range n.Status.Conditions {
				if cond.Type == corev1.NodeReady && cond.Status == corev1.ConditionTrue {
					isReady = true
					break
				}
			}

			gpuQty := "0"
			if qty, ok := n.Status.Capacity["nvidia.com/gpu"]; ok {
				gpuQty = qty.String()
			}

			nodes = append(nodes, NodeSummary{
				Name:        n.Name,
				Ready:       isReady,
				CPUCapacity: n.Status.Capacity.Cpu().String(),
				MemCapacity: n.Status.Capacity.Memory().String(),
				GPUCapacity: gpuQty,
				OSImage:     n.Status.NodeInfo.OSImage,
			})
		}

		c.JSON(http.StatusOK, gin.H{
			"total": len(nodes),
			"nodes": nodes,
		})
	})

	// 2. 查询所有 InferenceGuard 守护策略与实时健康统计
	v1.GET("/guards", func(c *gin.Context) {
		ctx, cancel := context.WithTimeout(c.Request.Context(), 5*time.Second)
		defer cancel()

		var guardList guardv1alpha1.InferenceGuardList
		if err := k8sClient.List(ctx, &guardList); err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}

		c.JSON(http.StatusOK, gin.H{
			"total": len(guardList.Items),
			"items": guardList.Items,
		})
	})

	// 3. 动态热修改守护策略参数（基于 RetryOnConflict 乐观锁保护）
	v1.PUT("/guards/:namespace/:name", func(c *gin.Context) {
		ns := c.Param("namespace")
		name := c.Param("name")

		var req struct {
			MaxRestartFailures  *int32 `json:"maxRestartFailures"`
			CircuitBreakerRatio *int32 `json:"circuitBreakerRatio"`
		}
		if err := c.ShouldBindJSON(&req); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "请求参数格式错误: " + err.Error()})
			return
		}

		ctx, cancel := context.WithTimeout(c.Request.Context(), 5*time.Second)
		defer cancel()

		err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
			var guard guardv1alpha1.InferenceGuard
			if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, &guard); err != nil {
				return err
			}
			if req.MaxRestartFailures != nil {
				guard.Spec.MaxRestartFailures = *req.MaxRestartFailures
			}
			if req.CircuitBreakerRatio != nil {
				guard.Spec.CircuitBreakerRatio = *req.CircuitBreakerRatio
			}
			return k8sClient.Update(ctx, &guard)
		})
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}

		c.JSON(http.StatusOK, gin.H{"message": "守护策略已实时热更新"})
	})

	// 4. 应急排障接口：手动一键摘除指定 Pod 流量标签
	v1.POST("/pods/:namespece/:name/isolate", func(c *gin.Context) {
		ns := c.Param("namespace")
		name := c.Param("name")

		ctx, cancel := context.WithTimeout(c.Request.Context(), 5*time.Second)
		defer cancel()

		err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
			var pod corev1.Pod
			if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, &pod); err != nil {
				return err
			}
			if pod.Labels == nil {
				pod.Labels = make(map[string]string)
			}
			pod.Labels["traffic.ai.infra.io/enabled"] = "false"
			return k8sClient.Update(ctx, &pod)
		})
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}

		c.JSON(http.StatusOK, gin.H{"message": "Pod " + name + " 已成功摘除服务流量"})
	})

	_ = r.Run(":8090")
}
