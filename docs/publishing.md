# Publishing to crates.io

All twelve names are free as of Dec 22, 2026 (`sieve` itself is taken; the
CLI crate is `sieveplate-ctl` and installs the `sieve` binary).

| Order | Crate | What it is |
|---|---|---|
| 1 | `sieveplate-store` | content store, event log, buckets, leases |
| 2 | `sieveplate-core` | cells, vats, turns, capabilities |
| 3 | `sieveplate-cells` | built-in cells (counter, kv, ...) |
| 4 | `sieveplate-fabric` | links between hosts, mesh routing |
| 5 | `sieveplate-jail` | process-cell sandbox |
| 6 | `sieveplate-engine` | host, recovery, cluster mode |
| 7 | `sieveplate-hearth` | versioned state (branches, diff) |
| 8 | `sieveplate-senses` | event sources |
| 9 | `sieveplate-sysdef` | system spec, plans |
| 10 | `sieveplate-microvm` | microVM cells (gated on KVM) |
| 11 | `sieveplate-ctl` | the `sieve` CLI |
| 12 | `sieveplate` | umbrella crate: `cargo add sieveplate` |

Not published: `sieveplate-os`, `sieveplate-testkit`, `sieveplate-validate`.

## One-time setup

1. Sign in at <https://crates.io> with the GitHub account that owns the repo.
2. Account Settings > API Tokens > New Token: scopes `publish-new` and
   `publish-update`; a 30-day expiry is fine.
3. In the repo: Settings > Secrets and variables > Actions > New repository
   secret, name `CARGO_REGISTRY_TOKEN`, value the token.

## Each release

1. Bump `version` in the root `Cargo.toml` (`[workspace.package]` and the
   internal entries under `[workspace.dependencies]`), merge.
2. Actions > `publish-crates` > Run workflow, tick "Really publish".
   The dry run goes first; a failure there publishes nothing.
3. crates.io lets a new account create 5 new crates at once, then about one
   every 10 minutes, so the first release takes about 70 minutes; the
   workflow waits by itself. Later releases (existing crates) go in minutes.
   A run that stops can be started again: published versions are skipped.

A published version can be yanked but never deleted or replaced, so check
the dry run and the version number before ticking the box.
