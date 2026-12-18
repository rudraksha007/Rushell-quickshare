# Rushell Quick Share (`modules/quickshare`)

Independently maintained Quick Share module for [Rushell](https://github.com/rudraksha007/Rushell).

## Contents

- `daemon/` — Rust background daemon (`rushell-quickshare`) exposing a Unix domain socket IPC (`$XDG_RUNTIME_DIR/rushell-quickshare.sock`) for discovery, visibility, and file transfers.
- `QuickShareService.qml` & `qmldir` — Quickshell singleton service used by Rushell's ShellFrame, Action Center, and Settings.

## Dependencies

Uses our fork of `open-quickshare` (`https://github.com/rudraksha007/open-quickshare`) as a pinned Cargo Git dependency in `daemon/Cargo.toml`.

## Build

```bash
cargo build --release --manifest-path daemon/Cargo.toml
```
