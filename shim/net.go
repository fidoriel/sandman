package main

import (
	"context"
	"fmt"
	"os/exec"
	"strings"
)

// While a pod's container is checkpointed it has no sockets, so the kernel
// would answer packets of the pod's established TCP connections (e.g. the
// proxy's response to the agent's request, or TCP keepalives) with a RST and
// kill them. The shim therefore drops all incoming packets in the pod's
// network namespace from before the dump until after the restore, so the peer
// only sees a pause and retransmits. This replaces CRIU's own network lock
// (criu runs with `network-lock skip`, see setup-node.sh).

const holdRule = "INPUT -m comment --comment sandman-hold -j DROP"

// holdNetwork starts dropping incoming packets in the network namespace at netnsPath.
func holdNetwork(ctx context.Context, netnsPath string) error {
	if netnsPath == "" {
		return fmt.Errorf("pod has no network namespace path")
	}
	// -C: already present is fine (e.g. a second container of the pod).
	if iptables(ctx, netnsPath, "-C "+holdRule) == nil {
		return nil
	}
	if err := iptables(ctx, netnsPath, "-I "+holdRule); err != nil {
		return fmt.Errorf("hold network: %w", err)
	}
	return nil
}

// releaseNetwork stops dropping incoming packets. Missing rule is not an error.
func releaseNetwork(ctx context.Context, netnsPath string) error {
	if netnsPath == "" {
		return nil
	}
	for iptables(ctx, netnsPath, "-C "+holdRule) == nil {
		if err := iptables(ctx, netnsPath, "-D "+holdRule); err != nil {
			return fmt.Errorf("release network: %w", err)
		}
	}
	return nil
}

func iptables(ctx context.Context, netnsPath, args string) error {
	cmd := exec.CommandContext(ctx, "nsenter", append([]string{"--net=" + netnsPath, "iptables", "-w"}, strings.Fields(args)...)...)
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("iptables %s: %w: %s", args, err, strings.TrimSpace(string(out)))
	}
	return nil
}
