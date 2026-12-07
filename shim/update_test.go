package main

import (
	"context"
	"testing"

	taskAPI "github.com/containerd/containerd/api/runtime/task/v3"
	"google.golang.org/protobuf/types/known/emptypb"
)

// fakeTasks records the Update calls that reach the runc service.
type fakeTasks struct {
	taskAPI.TTRPCTaskService
	updates []*taskAPI.UpdateTaskRequest
}

func (f *fakeTasks) Update(_ context.Context, r *taskAPI.UpdateTaskRequest) (*emptypb.Empty, error) {
	f.updates = append(f.updates, r)
	return &emptypb.Empty{}, nil
}

func TestUpdateWhileCheckpointedIsDeferred(t *testing.T) {
	inner := &fakeTasks{}
	s := newControlService(inner, &quietPublisher{quiet: map[string]bool{}})
	w := &workload{}
	s.workloads["c"] = w

	// awake: goes straight to runc
	if _, err := s.Update(context.Background(), &taskAPI.UpdateTaskRequest{ID: "c"}); err != nil || len(inner.updates) != 1 {
		t.Fatalf("awake: err %v, runc updates %d (want 1)", err, len(inner.updates))
	}

	// asleep: accepted, not passed on, the latest one is kept
	w.mode = asleepCkpt
	for i := 0; i < 2; i++ {
		if _, err := s.Update(context.Background(), &taskAPI.UpdateTaskRequest{ID: "c", Resources: nil, Annotations: map[string]string{"n": string(rune('a' + i))}}); err != nil {
			t.Fatalf("asleep: %v", err)
		}
	}
	if len(inner.updates) != 1 {
		t.Fatalf("asleep: update reached runc (%d calls)", len(inner.updates))
	}

	// wake: the last one is handed back for the caller to apply, once
	p := s.finishWake("c", w)
	if p == nil || p.Annotations["n"] != "b" {
		t.Fatalf("finishWake returned %v, want the last update", p)
	}
	if again := s.finishWake("c", w); again != nil {
		t.Fatalf("pending update returned twice: %v", again)
	}
	if w.mode != awake {
		t.Fatalf("mode %q after finishWake", w.mode)
	}

	// unknown container: passed through
	if _, err := s.Update(context.Background(), &taskAPI.UpdateTaskRequest{ID: "other"}); err != nil || len(inner.updates) != 2 {
		t.Fatalf("unknown id: err %v, runc updates %d (want 2)", err, len(inner.updates))
	}
}
