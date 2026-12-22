# sieveplate

Durable cell runtime: transactional, sleeping, capability-checked actors
that survive restarts and fail over across nodes.

This is the umbrella crate; it re-exports `sieveplate-core`,
`sieveplate-engine`, `sieveplate-fabric`, `sieveplate-store` and
`sieveplate-cells`. The `sieve` CLI is in `sieveplate-ctl`
(`cargo install sieveplate-ctl`).

Start here: [your first cell](https://github.com/ssmurfgg04-gif/sieveplate/blob/main/docs/your-first-cell.md).
