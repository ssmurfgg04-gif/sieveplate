# HTTP API (`[api]`)

`sieve run` can serve a small request/reply HTTP/1.1 API so applications in
any language can call a cell and get its answer, without embedding the Rust
crates.

```toml
[api]
listen = "127.0.0.1:7790"        # loopback: a token is optional
token_env = "SIEVE_API_TOKEN"    # NAME of the env var holding the token
timeout_ms = 5000                # per call
max_body_bytes = 1048576

[[api.allow]]                    # nothing is reachable without an entry
cell = "core/counter"
kinds = ["add", "get"]           # ["*"] allows every kind
```

| Request | Result |
|---|---|
| `POST /v1/call/{vat}/{cell}/{kind}` (body = payload bytes) | `200` with the cell's reply bytes |
| `POST /v1/send/{vat}/{cell}/{kind}` | `202` once the cell's vat accepted the message (one-way) |
| `GET /v1/health` | `200` while the process runs (no token needed) |
| `GET /v1/ready` | `200` once the system booted; `503` while shutting down (no token needed) |

`POST /v1/peer` is for the nodes of a [cluster](cluster-mode.md) only: they
hand each other messages there, and a request without the node's own seal is
refused.

Errors are JSON `{"error": "..."}`: `401` missing or wrong token, `403` not
in `[[api.allow]]` (or the cell lacks a capability), `404` unknown endpoint or
cell, `405` not POST, `413` body too large, `503` the cell's vat is
overloaded or closed (retry later), `504` no reply within `timeout_ms` (the
message may still have been applied), `500` the turn failed (it was rolled
back).

```bash
export SIEVE_API_TOKEN=$(head -c 24 /dev/urandom | base64)
sieve run -f examples/api.toml --root ./runtime &
printf '\x05\0\0\0\0\0\0\0' | curl -s -X POST --data-binary @- \
  -H "Authorization: Bearer $SIEVE_API_TOKEN" http://127.0.0.1:7790/v1/call/core/counter/add
curl -s -X POST -H "Authorization: Bearer $SIEVE_API_TOKEN" \
  http://127.0.0.1:7790/v1/call/core/counter/get | od -An -tu8     # 5
```

Rules the runtime enforces:

- A listener that is not on loopback must have `token_env` (the spec is
  refused otherwise); tokens shorter than 16 bytes are refused. Tokens are
  compared in constant time. With `SIEVE_API_TLS_CERT` and
  `SIEVE_API_TLS_KEY` the API speaks HTTPS only ([tls.md](tls.md)); without
  them, plain HTTP, which should not leave the machine.
- The token lives in the environment, never in the spec or its plan.
- Calls enter like any other external message: the cell still runs a
  transactional turn (rolled back on failure), and its own outgoing sends
  are still capability-checked.
- Health and readiness need no token, so load balancers can probe them.
