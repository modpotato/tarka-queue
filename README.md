# tarka-queue

A small Rust proxy that limits Tarka to **five concurrent chat completion
streams** across all clients connected to one process. If five streams are
open, the sixth request waits until a stream ends or a client disconnects.

## Quick start

With stable Rust installed, run this from the repository root.

```sh
cargo run --release --locked
```

Set your OpenAI-compatible client's base URL to
`http://127.0.0.1:8787/v1`. Keep your Tarka API key and model in the client
and enable streaming (`"stream": true`). The proxy forwards the request body
and authorization header to `https://tarka.rest/v1/chat/completions`.

To check the local listener without sending a request to Tarka, run
`curl http://127.0.0.1:8787/healthz`. It should return `ok`.

## How it works

- **Queue.** Requests enter the queue in upload completion order. Each
  request holds a slot until its response stream ends or the client
  disconnects. The queue has no length limit or wait timeout.
- **Keepalives.** While waiting for upstream headers, the proxy sends an
  SSE comment every 30 seconds. Before the first comment, it can return
  the upstream HTTP status. After that, it reports errors in the stream.
- **Backoff.** A `429` or `503` with a valid `Retry-After` pauses new sends
  for the whole queue. Clients handle retries.
- **Scope.** The only API route is `POST /v1/chat/completions`. Run one
  instance for a shared limit. Separate processes have independent queues.

Keep the proxy on a trusted network. It buffers queued prompts in memory
and has no client access controls of its own. A long queue of large prompts
can exhaust memory.

## Ports

The proxy binds to IPv4 loopback. Set `PORT` to change the default port
of `8787`. Set `EXTRA_PORT` to open a second loopback listener sharing
the same queue.

The optional `tarka-relay` binary lets a client that requires localhost
reach a proxy over an existing private tunnel. It listens on
`127.0.0.1:18787` and forwards raw TCP without adding encryption.
Pass the local interface's IPv4 address with port zero and the destination
IPv4 address with its listening port.

```sh
cargo run --release --locked -p tarka-relay -- "${SOURCE_IP}:0" "${DESTINATION_IP}:${DESTINATION_PORT}"
```

## Development

Tests use local mock servers and require no API key.

```sh
cargo test --locked --workspace
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets -- -D warnings
```

## License

[MIT](LICENSE)
