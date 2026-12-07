# sandman

Scale-to-zero for agents on Kubernetes. A containerd shim (`shim/`) can put a
pod's containers to sleep, an OpenAI-compatible HTTP proxy (`proxy/`) does it
around every generation request: sleep when the request starts, wake when the
final completion has been delivered (or the request dies).

```
agent pod ──POST /v1/chat/completions──> proxy ──> inference server
   ▲  sleep ─ control socket /run/sandman/<pod-uid>.sock ─ wake  │
   └────────────────── shim (per pod) ◄───────────────────────────┘
```

Generation requests are `POST` to `…/completions`, `…/responses`, `…/messages`
and `…/generate`. Everything else is forwarded untouched.

## Sleep backends

Set `backend=<name>` in `/etc/sandman/config` on the node (read on every sleep).

| backend   | what happens                                   | memory freed |
|-----------|------------------------------------------------|--------------|
| `freeze`  | cgroup freeze (default)                        | no           |
| `disk`    | CRIU checkpoint to `/var/lib/sandman/checkpoints` | yes       |
| `ramdisk` | CRIU checkpoint to a tmpfs                     | no (tmpfs)   |

`disk` and `ramdisk` are experimental and need a recent CRIU on the node
(`make -C shim node`). The shim drops the pod's incoming packets while it
sleeps so open TCP connections survive.

## In-place resize and the wake-up gate

With the `disk` backend the pod's memory is really free while it sleeps, so the
proxy shrinks its requests in place (`pods/resize`, like zeropod) and, before
waking it, raises them to what it needs while awake. Set that on the pod as
`sandman.io/wake-requests: '{"<container>":{"memory":"1Gi"}}'`.

That is the gate: the kubelet only grants the requests if the node has the
capacity, otherwise the resize stays `Deferred` and the pod stays asleep. The
proxy waits as long as it takes (only an infeasible request wakes it anyway).
The shim additionally waits before restoring until the cgroup hierarchy of the
container has room for the checkpointed memory. After `SANDMAN_LINGER` the
requests drop back to the idle level, which sandman remembers in the annotation
`sandman.io/initial-requests`. `SANDMAN_RESIZE=false` turns the resizing off.

The response is held back until the pod is awake, so it is not lost while the
pod has no sockets.

`SANDMAN_SLEEP_DELAY` (default `0s`) lets a generation request run that long
before the pod is put to sleep; a request that finishes earlier never sleeps.
Short sleeps cost a checkpoint and a restore, and with resizing a pod that gave
its capacity away may have to wait for it at the gate. With the Mistral API in
the Putnam benchmark 80 % of the answers took less than 5 s.

In kind the node is a container and the kubelet reports the host's RAM.
`make -C shim limit` limits it to 8 GiB and sets the kubelet's allocatable
memory to what the pods may use.

## Run (kind)

```sh
make -C shim kind      # cluster "sandman" with the runtime and RuntimeClass
make -C shim dev       # build the shim and copy it into the node
./test.sh              # end-to-end: a pod really freezes during a request
./load-test.sh disk    # 10 agents, random request times, memory over time
cd proxy && go test ./...
```

Mock inference server: 45 s per generation (`GEN_SECONDS`).
Results of `load-test.sh` land in `results/`.
