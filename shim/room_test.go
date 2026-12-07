package main

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func writeCgroup(t *testing.T, root, rel, max string, current, inactive int64) {
	t.Helper()
	dir := filepath.Join(root, rel)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	files := map[string]string{
		"memory.max":     max,
		"memory.current": fmt.Sprint(current),
		"memory.stat":    fmt.Sprintf("anon 1\ninactive_file %d\n", inactive),
	}
	for name, v := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(v+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

func TestHeadroomUsesTightestAncestor(t *testing.T) {
	root := t.TempDir()
	const mib = 1 << 20
	writeCgroup(t, root, "", "max", 0, 0)
	// kubepods: 2800 MiB limit, 1500 used of which 300 is droppable cache
	writeCgroup(t, root, "kubelet/kubepods", fmt.Sprint(2800*mib), 1500*mib, 300*mib)
	writeCgroup(t, root, "kubelet/kubepods/burstable", "max", 900*mib, 0)
	writeCgroup(t, root, "kubelet/kubepods/burstable/pod1", "max", 100*mib, 0)

	// the container's own cgroup (gone while it sleeps) is not looked at
	free, limited := headroom(root, "/kubelet/kubepods/burstable/pod1/ctr")
	if !limited || free != (2800-1200)*mib {
		t.Fatalf("headroom = %d MiB limited=%v, want %d MiB", free>>20, limited, 2800-1200)
	}
}

func TestHeadroomUnlimited(t *testing.T) {
	root := t.TempDir()
	writeCgroup(t, root, "kubelet/kubepods", "max", 5<<30, 0)
	if _, limited := headroom(root, "/kubelet/kubepods/burstable/pod1/ctr"); limited {
		t.Fatal("no limit anywhere must not gate the restore")
	}
}
