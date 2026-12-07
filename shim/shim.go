package main

import (
	"context"

	"github.com/containerd/containerd/v2/cmd/containerd-shim-runc-v2/manager"
	"github.com/containerd/containerd/v2/cmd/containerd-shim-runc-v2/task"
	"github.com/containerd/containerd/v2/pkg/shim"
	"github.com/containerd/containerd/v2/pkg/shutdown"
	"github.com/containerd/containerd/v2/plugins"
	"github.com/containerd/plugin"
	"github.com/containerd/plugin/registry"
)

func main() {
	shim.Run(context.Background(), manager.NewShimManager("io.containerd.sandman.v2"))
}

func init() {
	// Same as the stock runc v2 task plugin, but the task service is wrapped
	// so the shim also serves the pod's control socket, and its event
	// publisher is wrapped so a sleeping container is not reported as dead.
	registry.Register(&plugin.Registration{
		Type:     plugins.TTRPCPlugin,
		ID:       "task",
		Requires: []plugin.Type{plugins.EventPlugin, plugins.InternalPlugin},
		InitFn: func(ic *plugin.InitContext) (interface{}, error) {
			pp, err := ic.GetByID(plugins.EventPlugin, "publisher")
			if err != nil {
				return nil, err
			}
			ss, err := ic.GetByID(plugins.InternalPlugin, "shutdown")
			if err != nil {
				return nil, err
			}
			quiet := &quietPublisher{Publisher: pp.(shim.Publisher), quiet: map[string]bool{}}
			inner, err := task.NewTaskService(ic.Context, quiet, ss.(shutdown.Service))
			if err != nil {
				return nil, err
			}
			return newControlService(inner, quiet), nil
		},
	})
}
