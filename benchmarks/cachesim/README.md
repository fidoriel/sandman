# cachesim

Caching proxy for benchmarks. Replays an agent trajectory with the original timing.

```
agent pod → sandman-proxy → cachesim → real API
```

It sits **behind** the sandman proxy (the proxy finds the pod by source IP, and
the pod must sleep for as long as the original request took).

- Generation requests (`POST …/completions|responses|messages|generate`) are cached, everything else is passed through.
- Key: method, path, query and canonical JSON body (field order and whitespace do not matter). Set `SANDMAN_SEED` on the sandman proxy so keys stay stable.
- Miss: forward, stream to the client and record status, headers, every body chunk with its time offset, and the total duration. Only complete 2xx answers that reached the client are stored (a client that hangs up right after `data: [DONE]` counts as complete). First recording of a key wins.
- Hit: same status, headers and chunks at the recorded times (first byte, chunk spacing, end). `X-Cache: HIT|MISS`.

| env | default | |
|---|---|---|
| `TARGET_URL` | required | real API |
| `LISTEN_ADDR` | `:8001` | |
| `CACHE_DIR` | `/cache` | one JSON file per key; empty = memory only |
| `CACHE_MODE` | `auto` | `auto` record on miss, `replay` miss = 504 (never touches the API), `passthrough` |
| `KEY_MODE` | `body` | `body`: key on the whole request. `trajectory`: the messages with role `tool` are left out of the key (see below) |
| `LATENCY_SCALE` | `1` | multiplies simulated latency (`0.1` for quick runs) |

`KEY_MODE=trajectory` is for agents whose tools are not reproducible (`ls -l`
prints the start time of the pod, web tools are rate limited, builds print
timings): with `body` the changed tool output changes the request and the replay
misses. In `trajectory` mode the key ignores the tool messages and keeps the
rest, including the assistant messages of the history, which are the recorded
answers. The key then depends on where the request is in the trajectory, not on
what the tools returned: the agent still runs its tools for real, but its
answers do not depend on them. A body without a `messages` array is keyed as in
`body` mode. Recordings of one mode do not match the other: use a separate
`CACHE_DIR` per mode.

Record a run with `auto`, replay it with `replay`: a request that differs from
the recording shows up as a 504 and a `cache miss` log line instead of silently
calling the API. The recording is stored right after the last byte is sent, so
a request that follows within microseconds may still miss.

```sh
go test -race ./...
docker build -t cachesim:dev . && kind load docker-image cachesim:dev --name sandman
```
