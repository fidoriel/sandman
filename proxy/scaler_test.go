package main

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

func agentPod() *corev1.Pod {
	mem := resource.MustParse("128Mi")
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "agent", Namespace: "default"},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{
			Name:      "agent",
			Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceMemory: mem}},
		}}},
		// what a kubelet that has applied the current spec reports
		Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{
			Name:               "agent",
			AllocatedResources: corev1.ResourceList{corev1.ResourceMemory: mem},
		}}},
	}
}

func memRequest(t *testing.T, cs *fake.Clientset) string {
	t.Helper()
	p, err := cs.CoreV1().Pods("default").Get(context.Background(), "agent", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	q := p.Spec.Containers[0].Resources.Requests[corev1.ResourceMemory]
	return q.String()
}

func TestScalerDownAndUp(t *testing.T) {
	cs := fake.NewSimpleClientset(agentPod())
	s := &kubeScaler{cs: cs, poll: 10 * time.Millisecond}
	ctx := context.Background()

	if err := s.Down(ctx, agentPod()); err != nil {
		t.Fatal(err)
	}
	if got := memRequest(t, cs); got != "1Ki" {
		t.Fatalf("after Down memory request = %s, want 1Ki", got)
	}
	p, _ := cs.CoreV1().Pods("default").Get(ctx, "agent", metav1.GetOptions{})
	var initial requests
	if err := json.Unmarshal([]byte(p.Annotations[annInitialRequests]), &initial); err != nil || initial["agent"]["memory"] != "128Mi" {
		t.Fatalf("initial requests not remembered: %v %v", p.Annotations, err)
	}

	// A second Down must not overwrite the remembered requests with the shrunk ones.
	if err := s.Down(ctx, agentPod()); err != nil {
		t.Fatal(err)
	}
	if err := s.Up(ctx, agentPod()); err != nil {
		t.Fatal(err)
	}
	if got := memRequest(t, cs); got != "128Mi" {
		t.Fatalf("after Up memory request = %s, want 128Mi", got)
	}
}

func TestScalerUpWaitsForPendingResize(t *testing.T) {
	cs := fake.NewSimpleClientset(agentPod())
	s := &kubeScaler{cs: cs, poll: 10 * time.Millisecond}
	ctx := context.Background()
	if err := s.Down(ctx, agentPod()); err != nil {
		t.Fatal(err)
	}

	// The node is full: the kubelet keeps the resize pending, then frees up.
	p, _ := cs.CoreV1().Pods("default").Get(ctx, "agent", metav1.GetOptions{})
	p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodResizePending, Status: corev1.ConditionTrue, Reason: "Deferred"}}
	if _, err := cs.CoreV1().Pods("default").Update(ctx, p, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	go func() {
		time.Sleep(300 * time.Millisecond)
		p, _ := cs.CoreV1().Pods("default").Get(ctx, "agent", metav1.GetOptions{})
		p.Status.Conditions = nil
		_, _ = cs.CoreV1().Pods("default").Update(ctx, p, metav1.UpdateOptions{})
	}()

	start := time.Now()
	if err := s.Up(ctx, agentPod()); err != nil {
		t.Fatal(err)
	}
	if d := time.Since(start); d < 250*time.Millisecond {
		t.Fatalf("Up returned after %s while the resize was still pending", d)
	}
}

func TestScalerUpKeepsWaitingWhileNodeIsFull(t *testing.T) {
	cs := fake.NewSimpleClientset(agentPod())
	s := &kubeScaler{cs: cs, poll: 10 * time.Millisecond}
	ctx := context.Background()
	if err := s.Down(ctx, agentPod()); err != nil {
		t.Fatal(err)
	}
	p, _ := cs.CoreV1().Pods("default").Get(ctx, "agent", metav1.GetOptions{})
	p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodResizePending, Status: corev1.ConditionTrue, Reason: "Deferred", Message: "node is full"}}
	if _, err := cs.CoreV1().Pods("default").Update(ctx, p, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	// There is no deadline of its own: Up keeps waiting until ctx ends.
	waitCtx, cancel := context.WithTimeout(ctx, 150*time.Millisecond)
	defer cancel()
	err := s.Up(waitCtx, agentPod())
	if err == nil || !strings.Contains(err.Error(), "Deferred") {
		t.Fatalf("err = %v, want the wait to end with the pending resize named", err)
	}
}

func TestScalerUpWithoutPriorDownIsNoop(t *testing.T) {
	cs := fake.NewSimpleClientset(agentPod())
	s := &kubeScaler{cs: cs, poll: 10 * time.Millisecond}
	if err := s.Up(context.Background(), agentPod()); err != nil {
		t.Fatal(err)
	}
	if got := memRequest(t, cs); got != "128Mi" {
		t.Fatalf("memory request = %s", got)
	}
}

func TestScalerInfeasibleStopsWaiting(t *testing.T) {
	cs := fake.NewSimpleClientset(agentPod())
	s := &kubeScaler{cs: cs, poll: 10 * time.Millisecond}
	ctx := context.Background()
	if err := s.Down(ctx, agentPod()); err != nil {
		t.Fatal(err)
	}
	p, _ := cs.CoreV1().Pods("default").Get(ctx, "agent", metav1.GetOptions{})
	p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodResizePending, Status: corev1.ConditionTrue, Reason: "Infeasible"}}
	if _, err := cs.CoreV1().Pods("default").Update(ctx, p, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := s.Up(ctx, agentPod()); !errors.Is(err, errInfeasible) {
		t.Fatalf("err = %v, want errInfeasible (waiting would never end)", err)
	}
}

func TestScalerUpUsesWakeRequests(t *testing.T) {
	pod := agentPod()
	pod.Annotations = map[string]string{annWakeRequests: `{"agent":{"memory":"1Gi"}}`}
	cs := fake.NewSimpleClientset(pod)
	s := &kubeScaler{cs: cs, poll: 10 * time.Millisecond}
	ctx := context.Background()
	if err := s.Down(ctx, pod); err != nil {
		t.Fatal(err)
	}
	// the kubelet grants the wake-up level
	p, _ := cs.CoreV1().Pods("default").Get(ctx, "agent", metav1.GetOptions{})
	p.Status.ContainerStatuses[0].AllocatedResources = corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("1Gi")}
	if _, err := cs.CoreV1().Pods("default").Update(ctx, p, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := s.Up(ctx, pod); err != nil {
		t.Fatal(err)
	}
	if got := memRequest(t, cs); got != "1Gi" {
		t.Fatalf("wake-up memory request = %s, want 1Gi", got)
	}
	if err := s.Idle(ctx, pod); err != nil {
		t.Fatal(err)
	}
	if got := memRequest(t, cs); got != "128Mi" {
		t.Fatalf("idle memory request = %s, want 128Mi", got)
	}
}
