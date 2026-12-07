package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
)

// In-place resource scaling (KEP-1287, like zeropod's pod scaler): while a pod
// sleeps with its memory freed, its resource requests are shrunk so the node
// can use the capacity, and restored before the pod wakes up. The kubelet only
// accepts the restore if the node has the capacity, otherwise it keeps the
// resize pending: waiting for it is the wake-up gate.

const (
	annInitialRequests = "sandman.io/initial-requests" // idle level, remembered by sandman
	// annWakeRequests is set by the user on the pod: what the container needs
	// to be awake and working, e.g. {"agent":{"memory":"1Gi"}}. Restoring it is
	// the wake-up gate: the kubelet only grants it if the node has the capacity.
	annWakeRequests = "sandman.io/wake-requests"
	// Requests must stay above zero, else the QoS class would change, which a
	// resize is not allowed to do (zeropod does the same).
	scaledDownCPU    = "1m"
	scaledDownMemory = "1Ki"
)

// scaler resizes a pod's requests around a sleep.
type scaler interface {
	// Down shrinks the requests of the pod's containers.
	Down(ctx context.Context, pod *corev1.Pod) error
	// Up raises them to the wake-up level and waits until the kubelet has
	// granted it, i.e. the node has the capacity.
	Up(ctx context.Context, pod *corev1.Pod) error
	// Idle lowers them back to the idle level once the pod has settled.
	Idle(ctx context.Context, pod *corev1.Pod) error
}

// requests maps container name -> resource name -> quantity.
type requests map[string]map[string]string

type kubeScaler struct {
	cs   kubernetes.Interface
	poll time.Duration
}

// errInfeasible means the node can never grant the requests, so waiting for
// capacity is pointless.
var errInfeasible = errors.New("resize infeasible on this node")

func (s *kubeScaler) Down(ctx context.Context, pod *corev1.Pod) error {
	cur, err := s.cs.CoreV1().Pods(pod.Namespace).Get(ctx, pod.Name, metav1.GetOptions{})
	if err != nil {
		return err
	}
	initial, stored, err := initialRequests(cur)
	if err != nil {
		return err
	}
	if !stored { // remember what to restore; never overwrite
		if err := s.annotate(ctx, cur, initial); err != nil {
			return err
		}
	}
	scaled := requests{}
	for name, res := range initial {
		scaled[name] = map[string]string{}
		for r := range res {
			switch r {
			case string(corev1.ResourceMemory):
				scaled[name][r] = scaledDownMemory
			case string(corev1.ResourceCPU):
				scaled[name][r] = scaledDownCPU
			}
		}
	}
	return s.resize(ctx, cur, scaled)
}

func (s *kubeScaler) Up(ctx context.Context, pod *corev1.Pod) error {
	cur, err := s.cs.CoreV1().Pods(pod.Namespace).Get(ctx, pod.Name, metav1.GetOptions{})
	if err != nil {
		return err
	}
	initial, stored, err := initialRequests(cur)
	if err != nil || !stored {
		return err // never scaled down by us: nothing to restore
	}
	want, err := wakeRequests(cur, initial)
	if err != nil {
		return err
	}
	if err := s.resize(ctx, cur, want); err != nil {
		return err
	}
	return s.waitApplied(ctx, pod, want)
}

func (s *kubeScaler) Idle(ctx context.Context, pod *corev1.Pod) error {
	cur, err := s.cs.CoreV1().Pods(pod.Namespace).Get(ctx, pod.Name, metav1.GetOptions{})
	if err != nil {
		return err
	}
	initial, stored, err := initialRequests(cur)
	if err != nil || !stored {
		return err
	}
	return s.resize(ctx, cur, initial) // lowering is always granted
}

func (s *kubeScaler) annotate(ctx context.Context, pod *corev1.Pod, initial requests) error {
	val, err := json.Marshal(initial)
	if err != nil {
		return err
	}
	patch, err := json.Marshal(map[string]any{"metadata": map[string]any{
		"annotations": map[string]string{annInitialRequests: string(val)},
	}})
	if err != nil {
		return err
	}
	_, err = s.cs.CoreV1().Pods(pod.Namespace).Patch(ctx, pod.Name, types.MergePatchType, patch, metav1.PatchOptions{})
	return err
}

// resize patches the requests of the named containers through the resize subresource.
func (s *kubeScaler) resize(ctx context.Context, pod *corev1.Pod, want requests) error {
	var containers []map[string]any
	for name, res := range want {
		if len(res) == 0 {
			continue
		}
		containers = append(containers, map[string]any{
			"name":      name,
			"resources": map[string]any{"requests": res},
		})
	}
	if len(containers) == 0 {
		return nil
	}
	patch, err := json.Marshal(map[string]any{"spec": map[string]any{"containers": containers}})
	if err != nil {
		return err
	}
	_, err = s.cs.CoreV1().Pods(pod.Namespace).Patch(ctx, pod.Name, types.StrategicMergePatchType, patch, metav1.PatchOptions{}, "resize")
	return err
}

// waitApplied waits until the kubelet has allocated the wanted requests and no
// resize is pending, i.e. until the node has room. It has no deadline of its
// own: the pod stays asleep until there is capacity (or ctx ends).
func (s *kubeScaler) waitApplied(ctx context.Context, pod *corev1.Pod, want requests) error {
	waiting := time.Now()
	lastLog := time.Now()
	for {
		cur, err := s.cs.CoreV1().Pods(pod.Namespace).Get(ctx, pod.Name, metav1.GetOptions{})
		why := ""
		if err == nil {
			var done bool
			done, why = applied(cur, want)
			if done {
				return nil
			}
			if infeasible(cur) {
				return fmt.Errorf("%w: %s", errInfeasible, why)
			}
		} else {
			why = err.Error()
		}
		if time.Since(lastLog) >= 15*time.Second {
			slog.Info("waiting for node capacity to wake pod", "pod", pod.Namespace+"/"+pod.Name,
				"waited", time.Since(waiting).Round(time.Second).String(), "why", why)
			lastLog = time.Now()
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("waiting for capacity: %w: %s", ctx.Err(), why)
		case <-time.After(s.poll):
		}
	}
}

func infeasible(pod *corev1.Pod) bool {
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodResizePending && c.Status == corev1.ConditionTrue && c.Reason == "Infeasible" {
			return true
		}
	}
	return false
}

// applied reports whether the pod's status shows the wanted requests allocated.
func applied(pod *corev1.Pod, want requests) (bool, string) {
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodResizePending && c.Status == corev1.ConditionTrue {
			return false, fmt.Sprintf("resize pending: %s: %s", c.Reason, c.Message)
		}
	}
	for _, cs := range pod.Status.ContainerStatuses {
		for r, q := range want[cs.Name] {
			have, ok := cs.AllocatedResources[corev1.ResourceName(r)]
			if !ok {
				continue // kubelet does not report allocations; the condition is all we have
			}
			if want := resource.MustParse(q); have.Cmp(want) != 0 {
				return false, fmt.Sprintf("container %s %s allocated %s, want %s", cs.Name, r, have.String(), q)
			}
		}
	}
	return true, ""
}

// wakeRequests returns the requests for the awake, working pod: the idle ones
// overlaid with the user's annotation.
func wakeRequests(pod *corev1.Pod, initial requests) (requests, error) {
	want := requests{}
	for c, res := range initial {
		want[c] = map[string]string{}
		for r, q := range res {
			want[c][r] = q
		}
	}
	v, ok := pod.Annotations[annWakeRequests]
	if !ok {
		return want, nil
	}
	var override requests
	if err := json.Unmarshal([]byte(v), &override); err != nil {
		return nil, fmt.Errorf("parse %s: %w", annWakeRequests, err)
	}
	for c, res := range override {
		if want[c] == nil {
			want[c] = map[string]string{}
		}
		for r, q := range res {
			want[c][r] = q
		}
	}
	return want, nil
}

// initialRequests returns the requests to restore: the ones remembered in the
// annotation (stored=true), else the pod's current ones.
func initialRequests(pod *corev1.Pod) (req requests, stored bool, err error) {
	if v, ok := pod.Annotations[annInitialRequests]; ok {
		if err := json.Unmarshal([]byte(v), &req); err != nil {
			return nil, true, fmt.Errorf("parse %s: %w", annInitialRequests, err)
		}
		return req, true, nil
	}
	req = requests{}
	for _, c := range pod.Spec.Containers {
		res := map[string]string{}
		for _, r := range []corev1.ResourceName{corev1.ResourceCPU, corev1.ResourceMemory} {
			if q, ok := c.Resources.Requests[r]; ok {
				res[string(r)] = q.String()
			}
		}
		if len(res) > 0 {
			req[c.Name] = res
		}
	}
	return req, false, nil
}
