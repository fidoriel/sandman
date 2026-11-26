# sandman

K8s scale-to-zero via containerd shim v2 (`shim/`) + HTTP proxy (`proxy/`).

## Goal

The proxy speaks the OpenAI API and forwards all requests to the inference
server in the target pod, so an agent can live behind it. Freeze/wake goes
through the control socket `/run/sandman/<pod-uid>.sock`. On a generation
request (`POST` to `/v1/chat/completions`, `/v1/completions`, `/v1/responses`,
`/v1/messages` or `/v1/generate`) the proxy sleeps the container for the
duration of the request and unsleeps it again once the final completion has
been delivered (`stream=true`: last SSE chunk with `[DONE]`; `stream=false`:
end of the response) or the request dies (upstream error, client gone). Other
requests (e.g. `GET /v1/models`) are forwarded without sleeping.

## Dev env (kind)

- Cluster + containerd config + RuntimeClass `sandman`: `make -C shim kind`
- Build shim and copy it into the cluster: `make -C shim dev`
- Test the proxy locally: `cd proxy && go run .`
- Manual test: `kubectl apply -f test.yaml`
