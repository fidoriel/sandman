package main

import (
	"context"
	"sync"

	eventstypes "github.com/containerd/containerd/api/events"
	"github.com/containerd/containerd/v2/core/events"
	"github.com/containerd/containerd/v2/pkg/shim"
)

// quietPublisher drops the task events of containers that are being put to
// sleep (checkpointed) or woken up (restored). Without it containerd and the
// kubelet would see the checkpointed process exit and restart the container.
// The last dropped TaskExit is kept so it can be replayed if the container is
// killed while it sleeps.
type quietPublisher struct {
	shim.Publisher

	mu      sync.Mutex
	quiet   map[string]bool
	dropped map[string]publishedEvent
}

type publishedEvent struct {
	topic string
	event events.Event
}

func (q *quietPublisher) setQuiet(id string, on bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if on {
		q.quiet[id] = true
		return
	}
	delete(q.quiet, id)
	delete(q.dropped, id)
}

// replayExit publishes the TaskExit that was dropped for id, if any.
func (q *quietPublisher) replayExit(ctx context.Context, id string) {
	q.mu.Lock()
	ev, ok := q.dropped[id]
	delete(q.dropped, id)
	q.mu.Unlock()
	if ok {
		_ = q.Publisher.Publish(ctx, ev.topic, ev.event)
	}
}

func (q *quietPublisher) Publish(ctx context.Context, topic string, event events.Event) error {
	id, isExit := containerOf(event)
	if id != "" {
		q.mu.Lock()
		if q.quiet[id] {
			if isExit {
				if q.dropped == nil {
					q.dropped = map[string]publishedEvent{}
				}
				q.dropped[id] = publishedEvent{topic, event}
			}
			q.mu.Unlock()
			return nil
		}
		q.mu.Unlock()
	}
	return q.Publisher.Publish(ctx, topic, event)
}

// containerOf returns the container a lifecycle event belongs to.
func containerOf(event events.Event) (id string, isExit bool) {
	switch e := event.(type) {
	case *eventstypes.TaskCreate:
		return e.ContainerID, false
	case *eventstypes.TaskStart:
		return e.ContainerID, false
	case *eventstypes.TaskDelete:
		return e.ContainerID, false
	case *eventstypes.TaskExit:
		// Exits of exec'd processes have ID != ContainerID.
		return e.ContainerID, e.ID == e.ContainerID
	}
	return "", false
}
