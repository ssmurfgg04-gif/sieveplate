# Web search add-on for agent cells

Agent cells can search the web through one opt-in add-on. It is **off by
default**: nothing runs and nothing can reach it until a system spec turns
it on, and even then a cell can use it only with a capability for it.

## Turning it on and off

```toml
[web_search]
enabled = true                 # the switch; false (or no section) = off
provider = "searxng"           # "searxng" (default, no key) or "brave"
endpoint = "http://127.0.0.1:8888"   # SearXNG base URL; brave: optional API URL override
# api_key_env = "BRAVE_API_KEY"      # brave: NAME of the env var holding the key
max_results = 5                # 1..=20 per search
timeout_ms = 5000              # per search, 1..=60000
max_queries_per_minute = 30    # sliding one-minute window
vat = "addons"                 # its own vat by default
```

- **Off** (no section, or `enabled = false`): no search cell is created.
  A spec that gives any cell a capability for the search cell is rejected
  at `sieve apply` / `sieve run` with "the web search add-on, which is
  off". To switch it off after it was on, set `enabled = false` and keep
  the section: the search cell from the earlier run is recovered and
  refuses every search.
- **On**: `sieve run` creates the cell `<vat>/web_search` from the
  template `builtin:web_search` and prints
  `✓ web search add-on on: addons/web_search (...)`.

The API key is read from the environment variable named by `api_key_env`
when the system boots. It never appears in the spec, the plan or the
closure hash.

## Giving an agent access

Access goes through the normal capability path. A cell needs a CALL
capability for the search cell:

```toml
[[cell]]
name = "researcher"
template = "..."
caps = [{ to = "addons/web_search", rights = ["call"] }]
```

Inside the agent:

```rust
let pid = ctx.call("addons/web_search", "search", b"rust actor frameworks".to_vec())?;
ctx.pipe(pid, "core/researcher", "found")?; // results arrive as a `found` turn
```

A cell without the capability gets `NoCap` from `ctx.call`, like any other
unauthorised call.

## Protocol

- `search`: payload is the query (UTF-8), or JSON `{"q": "...", "n": 3}`.
  The reply is JSON `{"query": "...", "results": [{"title", "url",
  "snippet"}]}`. Queries are at most 512 bytes and may not contain control
  characters. Results keep only `http(s)` URLs; titles are cut at 300
  characters, snippets at 1,000, the response body at 2 MiB.
- `stats`: reply is the number of searches served (u64 LE).

A failed search (provider down, timeout, HTTP error, rate limit, bad
query) fails the turn, so the caller's promise fails with the reason.

## What it does and does not do

- Queries leave the host and go to the configured provider. Use a
  self-hosted SearXNG to keep them in your network.
- Search results are untrusted input to the agent; the add-on only trims
  them.
- The search runs on a blocking thread with the configured timeout inside
  its own vat, so a slow provider never holds up other cells. Searches
  are not durable turns (`persist_on_turn = false`); the count of searches
  served is the cell's only state.
- `sieve exec` keeps its network off regardless of this add-on.

Tests: `crates/sieveplate-cells/src/web_search.rs` (parsing, limits, rate
limit) and `crates/sieveplate-ctl/src/web_search_tests.rs` (off by
default, rejected capability while off, search through a capability
against a local SearXNG stand-in, refused without one, switched off after
being on).
