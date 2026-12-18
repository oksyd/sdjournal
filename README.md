# sdjournal

[![crates.io](https://img.shields.io/crates/v/sdjournal.svg)](https://crates.io/crates/sdjournal)
[![docs.rs](https://img.shields.io/docsrs/sdjournal)](https://docs.rs/sdjournal)
[![CI](https://github.com/oksyd/sdjournal/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/oksyd/sdjournal/actions/workflows/ci.yml)
[![MSRV](https://img.shields.io/badge/rust-1.100.1%2B-blue.svg)](Cargo.toml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](https://opensource.org/license/mit/)

A pure Rust library for reading and querying systemd journal files. Reads `*.journal`
files directly, without `libsystemd` or `journalctl`.

[API reference](https://docs.rs/sdjournal) · [Examples](examples/README.md) ·

## Features

- **Flexible queries** — field and unit filters, AND/OR conditions, time bounds, and reverse iteration.
- **Cursor checkpoints** — stable ordering across journal files and resume from native systemd cursors.
- **Live subscriptions** — share one reader across consumers, with bounded queues and optional Tokio integration.
- **Resource controls** — configurable parsing and open-file limits, optional memory mapping, and `OversizedEntryPolicy::Skip`.
- **Compression and verification** — LZ4, Zstandard, and XZ decoding; optional Forward Secure Sealing verification.

## Quick start

```bash
cargo add sdjournal
```

Read the ten newest entries for a systemd unit on Linux:

```rust
use sdjournal::{Journal, Result};

fn main() -> Result<()> {
    let journal = Journal::open_default()?;
    let mut query = journal.query();
    query.match_unit("sshd.service").reverse(true).limit(10);

    for item in query.iter()? {
        let entry = item?;
        if let Some(message) = entry.get("MESSAGE") {
            println!("{}", String::from_utf8_lossy(message));
        }
    }

    Ok(())
}
```

The process needs read access to the journal files. See the
[API tour](examples/tour.rs), [cursor checkpoint example](examples/checkpoint_follow.rs),
and [Tokio example](examples/follow_tokio.rs) for more usage patterns.

## Compatibility

Requires **Rust 1.100.1 or later**. Linux supports standard system journal discovery
and inotify-backed live watching. Other Unix hosts and Windows can read exported
journal files with `Journal::open_dir()` or `Journal::open_dirs()`.

## Feature flags

| Feature | Default | Purpose |
| --- | --- | --- |
| `mmap` | Yes | Opt-in mapping of immutable Linux files with write and shrink seals |
| `lz4` | Yes | LZ4 decompression |
| `zstd` | Yes | Zstandard decompression |
| `xz` | No | XZ decompression |
| `tokio` | No | Live subscriptions through a bounded Tokio receiver |
| `tracing` | No | Diagnostic events through `tracing` |
| `verify-seal` | No | Forward Secure Sealing verification with a systemd verification key |

Enable optional features with `cargo add sdjournal --features tokio`.
