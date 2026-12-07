package main

import (
	"bufio"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"
)

// Backends for `sleep`:
//
//	freeze   pause the container's cgroup; memory stays resident
//	disk     CRIU-checkpoint the container into a directory on disk
//	ramdisk  CRIU-checkpoint the container into a tmpfs
const (
	backendFreeze  = "freeze"
	backendDisk    = "disk"
	backendRamdisk = "ramdisk"

	configPath     = "/etc/sandman/config"
	defaultDiskDir = "/var/lib/sandman/checkpoints"
	defaultRamDir  = "/run/sandman-ramdisk"
	tmpfsMagic     = 0x01021994
)

type backendConfig struct {
	Backend string
	Dir     string // checkpoint directory (disk, ramdisk)
}

// loadBackend reads the configuration on every sleep, so the backend can be
// switched at runtime. Sources, later wins: defaults, SANDMAN_BACKEND and
// SANDMAN_DIR, then lines of the form `backend=disk` / `dir=/path` in
// /etc/sandman/config.
func loadBackend() (backendConfig, error) {
	cfg := backendConfig{Backend: backendFreeze}
	if v := os.Getenv("SANDMAN_BACKEND"); v != "" {
		cfg.Backend = v
	}
	cfg.Dir = os.Getenv("SANDMAN_DIR")
	if f, err := os.Open(configPath); err == nil {
		defer f.Close()
		sc := bufio.NewScanner(f)
		for sc.Scan() {
			k, v, ok := strings.Cut(strings.TrimSpace(sc.Text()), "=")
			if !ok || strings.HasPrefix(k, "#") {
				continue
			}
			switch strings.TrimSpace(k) {
			case "backend":
				cfg.Backend = strings.TrimSpace(v)
			case "dir":
				cfg.Dir = strings.TrimSpace(v)
			}
		}
	}
	switch cfg.Backend {
	case backendFreeze:
	case backendDisk:
		if cfg.Dir == "" {
			cfg.Dir = defaultDiskDir
		}
	case backendRamdisk:
		if cfg.Dir == "" {
			cfg.Dir = defaultRamDir
		}
	default:
		return cfg, fmt.Errorf("unknown backend %q (want freeze, disk or ramdisk)", cfg.Backend)
	}
	return cfg, nil
}

// prepare makes sure the checkpoint directory exists and, for ramdisk, is a tmpfs.
func (c backendConfig) prepare() error {
	if err := os.MkdirAll(c.Dir, 0o700); err != nil {
		return err
	}
	if c.Backend != backendRamdisk {
		return nil
	}
	var st syscall.Statfs_t
	if err := syscall.Statfs(c.Dir, &st); err != nil {
		return err
	}
	if st.Type == tmpfsMagic {
		return nil
	}
	if err := syscall.Mount("tmpfs", c.Dir, "tmpfs", 0, "size=4g,mode=0700"); err != nil {
		return fmt.Errorf("mount tmpfs on %s: %w", c.Dir, err)
	}
	return nil
}

func dirSize(path string) int64 {
	var n int64
	_ = filepath.WalkDir(path, func(_ string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			if info, err := d.Info(); err == nil {
				n += info.Size()
			}
		}
		return nil
	})
	return n
}
