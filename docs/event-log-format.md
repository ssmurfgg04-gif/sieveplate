# Event log record format

The audit event log (`EventLog`, one segment file per shard) holds a hash
chain of records: each record carries the hash of the record before it, so
any edit, insert, drop or reorder breaks the chain at that point and
`sieve store verify` reports it.

## Format 2 (binary, written since December 2026)

Every record is one frame:

```
0xB1 | len u32 LE | seq u64 LE | ts_ms u64 LE | frag | prev [32] | hash [32] | '\n'
frag = kind_len u16 LE | kind | n u16 LE | (k_len u32 LE | k | v_len u32 LE | v) * n
hash = SHA-256(0xB1 | len | seq ..= prev)
```

- `len` counts the bytes from `seq` up to and including the trailing `\n`.
- `prev` and `hash` are the raw 32-byte SHA-256 values; the first record of a
  chain has `prev` = 32 zero bytes.
- Attributes keep their order; keys and values are arbitrary bytes (UTF-8 in
  practice).
- The trailing `\n` lets a reader tell a torn last frame from a complete one;
  a frame cut short at the tail of a segment is ignored on replay, as a torn
  JSON line was.

Compared with format 1 this drops JSON escaping and parsing and the hex
encoding of both hashes from every turn.

## Format 1 (JSON lines, before December 2026)

One JSON object per line with `seq`, `ts_ms`, `kind`, `attrs`, and the hex
strings `prev` and `hash`. Readers still accept it.

## Mixed logs and migration

No migration step is needed. A store written by an older build opens as
usual: replay reads the JSON lines, takes the last record's hash as the chain
head, and new records are appended in format 2 with `prev` set to that hash.
One segment can hold both formats, and verification walks the chain across
the boundary because both formats compare the same raw 32-byte hashes.

An older build cannot read format-2 records, so downgrading after a newer
build has written to a store is not supported.

## Reading a log

The log is no longer plain text. To read it:

```
sieve store log --root <store> [--kind turn.ok] [--last 20]
```

prints each record as one JSON line with hex `prev` and `hash`, the same
shape format 1 used. The Rust API (`EventLog::read_records`, `EventRecord`)
returns hex strings for both formats, and `sieve store verify` checks the
chain for both.
