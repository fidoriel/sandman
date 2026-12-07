package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	taskAPI "github.com/containerd/containerd/api/runtime/task/v3"
	runcopts "github.com/containerd/containerd/api/types/runc/options"
	tasktypes "github.com/containerd/containerd/api/types/task"
	"github.com/containerd/containerd/v2/pkg/namespaces"
	"github.com/containerd/log"
	"github.com/containerd/ttrpc"
	"github.com/containerd/typeurl/v2"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
)

const (
	socketDir = "/run/sandman"

	// CRI annotations on the OCI spec.
	annContainerType = "io.kubernetes.cri.container-type"
	annSandboxUID    = "io.kubernetes.cri.sandbox-uid"
	typeSandbox      = "sandbox"
	typeContainer    = "container"
)

// How a workload container is currently asleep.
const (
	awake      = ""
	asleepFrz  = "freeze"
	asleepCkpt = "checkpoint"
)

// workload is one container of the pod that sleep/unsleep acts on.
type workload struct {
	create *taskAPI.CreateTaskRequest // replayed on restore
	ns     string                     // containerd namespace of the original request
	cgroup string                     // cgroup path of the container
	mode   string                     // awake, asleepFrz or asleepCkpt
	path   string                     // checkpoint directory while asleepCkpt
	wake   chan struct{}              // closed when a checkpointed container is awake again
	hold   []*os.File                 // stdout/stderr FIFO write ends held while asleep

	abandoned atomic.Bool // killed or deleted while asleep: stop waiting to be restored

	// Latest resize (in-place pod resize) that arrived while asleepCkpt. There is
	// no process to apply it to, so it is applied after the restore.
	pendingUpdate *taskAPI.UpdateTaskRequest
}

// controlService wraps the runc task service. One shim serves exactly one pod
// (sandbox). When the sandbox is created it opens /run/sandman/<pod-uid>.sock.
// The socket takes one-line commands and replies with one line ("ok" or
// "error: ..."):
//
//	sleep    put every workload container of the pod to sleep
//	unsleep  wake them
//
// How a container sleeps depends on the backend (see backend.go).
type controlService struct {
	taskAPI.TTRPCTaskService
	quiet *quietPublisher

	cmdMu sync.Mutex // serializes sleep/unsleep

	mu        sync.Mutex
	sandboxID string
	netnsPath string // network namespace of the pod
	sockPath  string
	ln        net.Listener
	workloads map[string]*workload
}

func newControlService(inner taskAPI.TTRPCTaskService, quiet *quietPublisher) *controlService {
	return &controlService{TTRPCTaskService: inner, quiet: quiet, workloads: map[string]*workload{}}
}

func (s *controlService) RegisterTTRPC(server *ttrpc.Server) error {
	taskAPI.RegisterTTRPCTaskService(server, s)
	return nil
}

func (s *controlService) workload(id string) *workload {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.workloads[id]
}

func (s *controlService) Create(ctx context.Context, r *taskAPI.CreateTaskRequest) (*taskAPI.CreateTaskResponse, error) {
	resp, err := s.TTRPCTaskService.Create(ctx, r)
	if err != nil {
		return resp, err
	}
	spec := readSpec(r.Bundle)
	typ, uid, netns := spec.containerType, spec.podUID, spec.netns
	log.G(ctx).Infof("sandman: create id=%s type=%q uid=%q", r.ID, typ, uid)
	s.mu.Lock()
	defer s.mu.Unlock()
	switch typ {
	case typeSandbox:
		if uid == "" {
			log.G(ctx).Warn("sandman: sandbox has no pod uid, no control socket")
			break
		}
		s.netnsPath = netns
		if err := s.listen(ctx, r.ID, uid); err != nil {
			log.G(ctx).WithError(err).Error("sandman: open control socket")
		}
	case typeContainer:
		ns, _ := namespaces.Namespace(ctx)
		s.workloads[r.ID] = &workload{create: proto.Clone(r).(*taskAPI.CreateTaskRequest), ns: ns, cgroup: spec.cgroupsPath}
	}
	return resp, nil
}

func (s *controlService) Delete(ctx context.Context, r *taskAPI.DeleteRequest) (*taskAPI.DeleteResponse, error) {
	if r.ExecID != "" {
		// An exec'd process ended (e.g. kubectl exec), not the container.
		return s.TTRPCTaskService.Delete(ctx, r)
	}
	if w := s.workload(r.ID); w != nil && w.mode == asleepCkpt {
		w.abandoned.Store(true) // lets a restore that waits for room give up
		s.abandonSleep(ctx, r.ID, w)
	}
	resp, err := s.TTRPCTaskService.Delete(ctx, r)
	s.mu.Lock()
	defer s.mu.Unlock()
	if r.ID == s.sandboxID {
		s.closeSocket()
	}
	delete(s.workloads, r.ID)
	return resp, err
}

// Kill of a checkpointed container: nothing runs, so there is nothing to
// signal. Report the exit that was held back and let the kill succeed.
func (s *controlService) Kill(ctx context.Context, r *taskAPI.KillRequest) (*emptypb.Empty, error) {
	if w := s.workload(r.ID); w != nil && r.ExecID == "" && w.mode == asleepCkpt {
		log.G(ctx).Infof("sandman: kill of sleeping container %s", r.ID)
		w.abandoned.Store(true)
		s.abandonSleep(ctx, r.ID, w)
		return &emptypb.Empty{}, nil
	}
	return s.TTRPCTaskService.Kill(ctx, r)
}

// Wait must not return when a container exits only because it was
// checkpointed: containerd would treat that as the container dying.
func (s *controlService) Wait(ctx context.Context, r *taskAPI.WaitRequest) (*taskAPI.WaitResponse, error) {
	for {
		resp, err := s.TTRPCTaskService.Wait(ctx, r)
		w := s.workload(r.ID)
		if w == nil || r.ExecID != "" {
			return resp, err
		}
		s.mu.Lock()
		wake := w.wake
		s.mu.Unlock()
		if wake == nil {
			return resp, err
		}
		select {
		case <-wake: // woken (or killed): wait on the new process
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// Update is a resource update from the kubelet (in-place pod resize). A
// checkpointed container has no process, and runc refuses with "cannot update a
// stopped container": the kubelet would keep the old requests and the node never
// gets the capacity of a sleeping pod back. So the update is accepted while the
// container sleeps and applied after the restore.
func (s *controlService) Update(ctx context.Context, r *taskAPI.UpdateTaskRequest) (*emptypb.Empty, error) {
	if w := s.workload(r.ID); w != nil {
		s.mu.Lock()
		if w.mode == asleepCkpt {
			w.pendingUpdate = proto.Clone(r).(*taskAPI.UpdateTaskRequest)
			s.mu.Unlock()
			log.G(ctx).Infof("sandman: update of %s while asleep, applied after the restore", r.ID)
			return &emptypb.Empty{}, nil
		}
		s.mu.Unlock()
	}
	return s.TTRPCTaskService.Update(ctx, r)
}

func (s *controlService) State(ctx context.Context, r *taskAPI.StateRequest) (*taskAPI.StateResponse, error) {
	resp, err := s.TTRPCTaskService.State(ctx, r)
	if err == nil && r.ExecID == "" {
		if w := s.workload(r.ID); w != nil && w.mode == asleepCkpt {
			resp.Status = tasktypes.Status_PAUSED
			resp.ExitStatus, resp.ExitedAt = 0, nil
		}
	}
	return resp, err
}

func (s *controlService) Shutdown(ctx context.Context, r *taskAPI.ShutdownRequest) (*emptypb.Empty, error) {
	s.mu.Lock()
	s.closeSocket()
	s.mu.Unlock()
	return s.TTRPCTaskService.Shutdown(ctx, r)
}

// listen must be called with s.mu held.
func (s *controlService) listen(ctx context.Context, sandboxID, uid string) error {
	if err := os.MkdirAll(socketDir, 0o755); err != nil {
		return err
	}
	path := filepath.Join(socketDir, uid+".sock")
	_ = os.Remove(path) // stale socket of a previous shim
	ln, err := net.Listen("unix", path)
	if err != nil {
		return err
	}
	// The proxy runs as an unprivileged user.
	if err := os.Chmod(path, 0o666); err != nil {
		ln.Close()
		return err
	}
	s.sandboxID, s.sockPath, s.ln = sandboxID, path, ln
	log.G(ctx).WithField("socket", path).Info("sandman: control socket ready")
	go s.serve(ln)
	return nil
}

// closeSocket must be called with s.mu held.
func (s *controlService) closeSocket() {
	if s.ln == nil {
		return
	}
	s.ln.Close()
	_ = os.Remove(s.sockPath)
	s.ln, s.sockPath = nil, ""
}

func (s *controlService) serve(ln net.Listener) {
	for {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		go s.handle(c)
	}
}

func (s *controlService) handle(c net.Conn) {
	defer c.Close()
	_ = c.SetReadDeadline(time.Now().Add(10 * time.Second))
	line, err := bufio.NewReader(c).ReadString('\n')
	if err != nil {
		return
	}
	_ = c.SetDeadline(time.Time{}) // a wake-up may wait for room as long as it takes
	ctx := context.Background()
	var cmdErr error
	reply := "ok"
	switch cmd := strings.TrimSpace(line); cmd {
	case "sleep":
		var backend string
		backend, cmdErr = s.sleep(ctx)
		reply = "ok backend=" + backend
	case "unsleep":
		cmdErr = s.unsleep(ctx)
	default:
		cmdErr = fmt.Errorf("unknown command %q", cmd)
	}
	if cmdErr != nil {
		log.G(ctx).WithError(cmdErr).Error("sandman: control command failed")
		fmt.Fprintf(c, "error: %v\n", cmdErr)
		return
	}
	fmt.Fprintln(c, reply)
}

func (s *controlService) ids() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	ids := make([]string, 0, len(s.workloads))
	for id := range s.workloads {
		ids = append(ids, id)
	}
	return ids
}

// sleep puts the pod to sleep and returns the backend it used.
func (s *controlService) sleep(ctx context.Context) (string, error) {
	s.cmdMu.Lock()
	defer s.cmdMu.Unlock()
	cfg, err := loadBackend()
	if err != nil {
		return "", err
	}
	if cfg.Backend != backendFreeze {
		if err := cfg.prepare(); err != nil {
			return "", fmt.Errorf("prepare %s backend: %w", cfg.Backend, err)
		}
	}
	var errs []error
	for _, id := range s.ids() {
		w := s.workload(id)
		if w == nil || w.mode != awake {
			continue
		}
		start := time.Now()
		var err error
		if cfg.Backend == backendFreeze {
			_, err = s.TTRPCTaskService.Pause(ctx, &taskAPI.PauseRequest{ID: id})
			if err == nil {
				w.mode = asleepFrz
			}
		} else {
			err = s.checkpointOut(ctx, id, w, cfg)
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", id, err))
			continue
		}
		log.G(ctx).Infof("sandman: slept %s backend=%s took=%s", id, cfg.Backend, time.Since(start).Round(time.Millisecond))
	}
	return cfg.Backend, errors.Join(errs...)
}

func (s *controlService) unsleep(ctx context.Context) error {
	s.cmdMu.Lock()
	defer s.cmdMu.Unlock()
	var errs []error
	for _, id := range s.ids() {
		w := s.workload(id)
		if w == nil {
			continue
		}
		start := time.Now()
		var err error
		switch w.mode {
		case asleepFrz:
			_, err = s.TTRPCTaskService.Resume(ctx, &taskAPI.ResumeRequest{ID: id})
			if err == nil {
				w.mode = awake
			}
		case asleepCkpt:
			err = s.restore(ctx, id, w)
		default:
			continue
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", id, err))
			continue
		}
		log.G(ctx).Infof("sandman: woke %s took=%s", id, time.Since(start).Round(time.Millisecond))
	}
	return errors.Join(errs...)
}

// checkpointOut dumps the container with CRIU and lets its process exit. The
// container stays registered with containerd as if it were still there.
func (s *controlService) checkpointOut(ctx context.Context, id string, w *workload, cfg backendConfig) error {
	path := filepath.Join(cfg.Dir, id)
	if err := os.MkdirAll(path, 0o700); err != nil {
		return err
	}
	opts, err := typeurl.MarshalAnyToProto(&runcopts.CheckpointOptions{Exit: true, OpenTcp: true, FileLocks: true})
	if err != nil {
		return err
	}

	// Keep the pod's TCP peers waiting instead of reset while nothing runs.
	if err := holdNetwork(ctx, s.netns()); err != nil {
		_ = os.RemoveAll(path)
		return err
	}

	// containerd's log readers see EOF once the last writer of a FIFO is
	// gone and then never read again, so the restored process could not open
	// them. Hold a write end of each while the container is asleep.
	w.hold = holdFIFOs(ctx, w.create.Stdout, w.create.Stderr)

	// From here until the container is awake again, its exit is not real.
	s.quiet.setQuiet(id, true)
	s.mu.Lock()
	w.wake = make(chan struct{})
	s.mu.Unlock()
	rollback := func() {
		s.quiet.setQuiet(id, false)
		s.mu.Lock()
		close(w.wake)
		w.wake = nil
		s.mu.Unlock()
		_ = os.RemoveAll(path)
		closeFiles(&w.hold)
		s.releaseHold(ctx)
	}

	if _, err := s.TTRPCTaskService.Checkpoint(ctx, &taskAPI.CheckpointTaskRequest{ID: id, Path: path, Options: opts}); err != nil {
		rollback()
		return fmt.Errorf("checkpoint: %w", err)
	}
	// Let the exit of the checkpointed process settle so its (dropped)
	// events cannot leak out after wake-up.
	wctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if _, err := s.TTRPCTaskService.Wait(wctx, &taskAPI.WaitRequest{ID: id}); err != nil {
		log.G(ctx).WithError(err).Warn("sandman: waiting for checkpointed process to exit")
	}
	time.Sleep(100 * time.Millisecond)

	w.path, w.mode = path, asleepCkpt
	log.G(ctx).Infof("sandman: checkpoint of %s: %d bytes in %s", id, dirSize(path), path)
	return nil
}

// restore recreates the container from its checkpoint under the same ID.
func (s *controlService) restore(ctx context.Context, id string, w *workload) error {
	// Create and Start need the containerd namespace of the original request.
	ctx = namespaces.WithNamespace(ctx, w.ns)

	// Wait until the cgroup hierarchy has room for the checkpointed memory.
	// The pod stays asleep meanwhile; nothing is torn down yet.
	if !waitForRoom(ctx, id, w.cgroup, dirSize(w.path)*105/100, w.abandoned.Load) {
		return fmt.Errorf("container was removed while waiting for room")
	}
	if _, err := s.TTRPCTaskService.Delete(ctx, &taskAPI.DeleteRequest{ID: id}); err != nil {
		return fmt.Errorf("delete checkpointed task: %w", err)
	}
	req := proto.Clone(w.create).(*taskAPI.CreateTaskRequest)
	req.Checkpoint = w.path
	err := func() error {
		if _, err := s.TTRPCTaskService.Create(ctx, req); err != nil {
			return fmt.Errorf("create from checkpoint: %w", err)
		}
		if _, err := s.TTRPCTaskService.Start(ctx, &taskAPI.StartRequest{ID: id}); err != nil {
			return fmt.Errorf("restore: %w", err)
		}
		return nil
	}()
	if err != nil {
		// The old task is gone and the new one did not come up. Report the
		// held-back exit so the kubelet sees the container die and restarts
		// it, instead of leaving the pod stuck.
		log.G(ctx).WithError(err).Errorf("sandman: restore of %s failed, reporting container as exited", id)
		s.quiet.replayExit(ctx, id)
		_ = os.RemoveAll(w.path)
		s.finishWake(id, w)
		s.releaseHold(ctx)
		return err
	}
	_ = os.RemoveAll(w.path)
	pending := s.finishWake(id, w)
	s.releaseHold(ctx)
	if pending != nil {
		if _, err := s.TTRPCTaskService.Update(ctx, pending); err != nil {
			log.G(ctx).WithError(err).Warnf("sandman: apply the update of %s that arrived while asleep", id)
		}
	}
	return nil
}

// abandonSleep ends the sleeping state without restoring (container killed or
// deleted while asleep): the held-back exit becomes real.
func (s *controlService) abandonSleep(ctx context.Context, id string, w *workload) {
	s.cmdMu.Lock()
	defer s.cmdMu.Unlock()
	if w.mode != asleepCkpt {
		return
	}
	_ = os.RemoveAll(w.path)
	s.quiet.replayExit(ctx, id)
	s.finishWake(id, w)
	s.releaseHold(ctx)
}

func (s *controlService) netns() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.netnsPath
}

// releaseHold lifts the packet hold once no workload of the pod is asleep.
func (s *controlService) releaseHold(ctx context.Context) {
	s.mu.Lock()
	for _, w := range s.workloads {
		if w.mode == asleepCkpt || w.wake != nil {
			s.mu.Unlock()
			return
		}
	}
	netns := s.netnsPath
	s.mu.Unlock()
	if err := releaseNetwork(ctx, netns); err != nil {
		log.G(ctx).WithError(err).Error("sandman: release network hold")
	}
}

// holdFIFOs opens a write end of each FIFO so its reader does not see EOF.
func holdFIFOs(ctx context.Context, paths ...string) []*os.File {
	var files []*os.File
	for _, p := range paths {
		if p == "" || !strings.HasPrefix(p, "/") {
			continue
		}
		f, err := os.OpenFile(p, os.O_WRONLY|syscall.O_NONBLOCK, 0)
		if err != nil {
			log.G(ctx).WithError(err).Warnf("sandman: hold fifo %s", p)
			continue
		}
		files = append(files, f)
	}
	return files
}

func closeFiles(files *[]*os.File) {
	for _, f := range *files {
		_ = f.Close()
	}
	*files = nil
}

// finishWake ends the sleeping state. It returns the resource update that
// arrived while the container slept, if any, for the caller to apply.
func (s *controlService) finishWake(id string, w *workload) *taskAPI.UpdateTaskRequest {
	s.quiet.setQuiet(id, false)
	closeFiles(&w.hold)
	w.abandoned.Store(false)
	s.mu.Lock()
	defer s.mu.Unlock()
	w.mode, w.path = awake, ""
	if w.wake != nil {
		close(w.wake)
		w.wake = nil
	}
	pending := w.pendingUpdate
	w.pendingUpdate = nil
	return pending
}

// ociSpec is the part of the bundle's OCI config we need.
type ociSpec struct {
	containerType string
	podUID        string
	netns         string // network namespace path
	cgroupsPath   string
}

// readSpec reads the CRI container type, the sandbox pod UID, the network
// namespace path and the cgroup path from the bundle's OCI config.
func readSpec(bundle string) ociSpec {
	data, err := os.ReadFile(filepath.Join(bundle, "config.json"))
	if err != nil {
		return ociSpec{}
	}
	var spec struct {
		Annotations map[string]string `json:"annotations"`
		Linux       struct {
			CgroupsPath string `json:"cgroupsPath"`
			Namespaces  []struct {
				Type string `json:"type"`
				Path string `json:"path"`
			} `json:"namespaces"`
		} `json:"linux"`
	}
	if json.Unmarshal(data, &spec) != nil {
		return ociSpec{}
	}
	out := ociSpec{
		containerType: spec.Annotations[annContainerType],
		podUID:        spec.Annotations[annSandboxUID],
		cgroupsPath:   spec.Linux.CgroupsPath,
	}
	for _, ns := range spec.Linux.Namespaces {
		if ns.Type == "network" {
			out.netns = ns.Path
		}
	}
	return out
}
