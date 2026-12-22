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

## Packaging

`rushell-quickshare` is bundled into the `rushell-files` Arch Linux package (`/usr/bin/rushell-quickshare`), while `QuickShareService.qml` and `qmldir` are shipped with the core `rushell` package (`/usr/share/rushell/main/modules/quickshare/`) because `ActionCenter.qml` and `ShellFrame.qml` import them directly.

When a GitHub Release is published in this repository, `.github/workflows/release-arch.yml` can trigger a `rushell-files` rebuild in the central `rudraksha007/Rushell` pacman repository if `RUSHELL_REPO_DISPATCH_TOKEN` is configured.

Install via pacman:

```bash
sudo pacman -S rushell-files
```

See the main [Rushell ARCH_REPO.md](https://github.com/rudraksha007/Rushell/blob/master/docs/ARCH_REPO.md) for repository configuration and secret setup.
