package main

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/containerd/log"
)

const cgroupRoot = "/sys/fs/cgroup"

// A restore needs the checkpointed memory back. If an ancestor cgroup of the
// container (typically kubepods, capped to the node's allocatable memory) has
// no headroom left, the kernel would OOM-kill something, possibly another pod.
// So the restore waits until there is room, however long that takes.

// headroom returns how much more memory the tightest limit among the ancestors
// of the cgroup at path (relative to root) can still take. limited is false if
// no ancestor has a limit. Page cache that can be dropped does not count as used.
func headroom(root, path string) (free int64, limited bool) {
	dir := filepath.Dir(filepath.Join(root, path)) // the container's own cgroup is gone while it sleeps
	for strings.HasPrefix(dir, root) && dir != filepath.Dir(root) {
		if max, ok := readInt(filepath.Join(dir, "memory.max")); ok {
			cur, _ := readInt(filepath.Join(dir, "memory.current"))
			reclaimable := statValue(filepath.Join(dir, "memory.stat"), "inactive_file")
			if h := max - (cur - reclaimable); !limited || h < free {
				free, limited = h, true
			}
		}
		if dir == root {
			break
		}
		dir = filepath.Dir(dir)
	}
	return free, limited
}

// waitForRoom blocks until the cgroup hierarchy of the container has at least
// need bytes of headroom. A container whose cgroup path is unknown is not gated.
// It returns false if abandoned() turns true first (the pod is being deleted).
func waitForRoom(ctx context.Context, id, cgroupPath string, need int64, abandoned func() bool) bool {
	if cgroupPath == "" || !strings.HasPrefix(cgroupPath, "/") {
		return true // systemd-style path ("slice:prefix:name"): not supported
	}
	started, last := time.Now(), time.Time{}
	for {
		free, limited := headroom(cgroupRoot, cgroupPath)
		if !limited || free >= need {
			if !last.IsZero() {
				log.G(ctx).Infof("sandman: room for %s after %s", id, time.Since(started).Round(time.Millisecond))
			}
			return true
		}
		if abandoned() {
			return false
		}
		if time.Since(last) >= 10*time.Second {
			log.G(ctx).Infof("sandman: waiting for room to restore %s: need %d MiB, free %d MiB", id, need>>20, free>>20)
			last = time.Now()
		}
		time.Sleep(500 * time.Millisecond)
	}
}

func readInt(path string) (int64, bool) {
	b, err := os.ReadFile(path)
	if err != nil {
		return 0, false
	}
	s := strings.TrimSpace(string(b))
	if s == "max" {
		return 0, false
	}
	n, err := strconv.ParseInt(s, 10, 64)
	return n, err == nil
}

func statValue(path, key string) int64 {
	b, err := os.ReadFile(path)
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(b), "\n") {
		if k, v, ok := strings.Cut(line, " "); ok && k == key {
			n, _ := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
			return n
		}
	}
	return 0
}
