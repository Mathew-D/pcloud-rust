# pcloudrs

A lightweight Rust reimplementation of the pCloud console client (`pcloudcc`).
Syncs your pCloud account to a local FUSE mount with a system-tray frontend
and an optional GTK4 configuration window. No Electron, no embedded browser —
the tray binary is a few MB and idles at ~0 CPU.

## Components

| Binary | Purpose |
|---|---|
| `pcloudrs` | Daemon + CLI: auth, sync engine, FUSE mount (`~/pCloudDrive`), RPC socket |
| `pcloudrs-tray` | Launcher + StatusNotifierItem tray icon: auto-starts the daemon, shows status, prompts for credentials/2FA via zenity, manages lifecycle |
| `pcloudrs-gui` | GTK4 settings window — mount point, cache size, log level/path, save-password/trusted-device → `~/.config/pcloudrs/config.json` (applied on next daemon start) |

The intended daily flow is just `pcloudrs-tray`: it spawns `pcloudrs -d` if
the daemon isn't running, restarts it if it dies, asks for sign-in
credentials when needed, and `Quit (stops daemon)` finalizes the daemon and
releases the mount.
Open **Settings…** in the tray menu to edit settings. Save applies them on
the next daemon start; Cancel discards changes. The save-password choice also
applies immediately to sign-ins made from the tray.
Use **Open Mount** in the tray menu to open the active mount in the system
file manager (requires `xdg-open`); the option is available while mounted.
Disabling **Save password** prevents future password saves but does not remove
a password already stored in the database.

File-manager copies that use a temporary staging folder are supported.
pCloud does not provide an atomic no-overwrite file rename, so publishing such
copies uses a server-side copy followed by deletion of the staging file.
Other clients may briefly see both files, and a failure may leave a duplicate.

## Build

### Cargo

GTK4 development libraries and pkg-config are required to build the settings window.
The settings window requires a Wayland session.

```bash
cargo build --release --workspace   # → target/release/{pcloudrs,pcloudrs-tray,pcloudrs-gui}
cargo test                          # unit + mock-API + stress suite
# Opt-in: makes calls to the live pCloud API.
cargo test --test live_api -- --ignored
```

The live API tests create temporary files/folders in the account and attempt
to clean them up; a test failure may leave them behind.

The isolated FUSE test is separate and requires mount permission:
`cargo test --test fuse_copy -- --ignored`.

### Nix (NixOS)

```bash
nix build .#pcloudrs     # result/bin/{pcloudrs,pcloudrs-tray,pcloudrs-gui}
nix run .               # launches pcloudrs-tray (mainProgram)
nix run . -- --daemon   # tray detaches; terminal returns immediately
nix develop             # dev shell
```

The flake also provides:

- A **pCloud Rust** application launcher and icon when the package is installed
  through your Nix configuration. The launcher starts `pcloudrs-tray`.
- `nixosModules.default` — enables `programs.fuse` (setuid `fusermount3`
  wrapper, required for unprivileged FUSE mounts)
- `homeManagerModules.default` — `services.pcloudrs-tray.enable = true`
  autostarts the tray as a systemd user service

## Usage

```bash
# One-shot: everything (recommended)
pcloudrs-tray

# Or manage the daemon directly
pcloudrs -u you@example.com -p -f          # foreground, asks password
pcloudrs -d                                # daemonize (uses saved creds)
pcloudrs cmd status                        # RPC: status|pending|sync …|tfa|auth|finalize
pcloudrs cmd finalize                      # graceful stop + unmount

# Sync folders
pcloudrs sync add ~/Documents /Documents    # two-way sync
pcloudrs sync add ~/Photos --type upload    # upload-only
pcloudrs sync add ~/Mirror --type download  # download-only
pcloudrs sync list
```

`sync add` accepts `--type sync|upload|download` per folder (overrides the
daemon-wide `--sync-type`). When a daemon is running the command is forwarded
over RPC, so the per-folder type still applies.

Data lives in `~/.pcloud/` (`data.db`, `debug.log`, `prpc.sock`,
`fs-events.log`) — the same locations the original C client used, so an
existing `data.db` is reused as-is. See LOG-MANAGEMENT.md for log levels,
the `--fs-event-log` filesystem-events log, `--cache-size`, and SIGUSR2
log-reopen for logrotate.

## Sync semantics

- Remote creates/modifies download into the local tree; local creates/edits
  upload. Deletes and renames/moves propagate in both directions for
  `sync`-type folders (upload-only and download-only folders propagate in
  their single direction).
- **Conflicts:** if a file is modified both locally and remotely, the local
  version wins — the remote change is not applied and the local file uploads.
- Deletion propagation is conservative: a remote delete only fires when the
  scanner actually saw the parent directory, so unreadable or transiently
  missing paths can't cause spurious remote deletes.
- Downloads set the local mtime to the remote mtime, so a freshly synced file
  isn't immediately re-uploaded.
- File content is cached under `~/.pcloud/Cache/fs/` and evicted LRU-style
  past `--cache-size` (see LOG-MANAGEMENT.md).

## FUSE write & upload semantics

Writes through the mount are staged to a local tmp file and uploaded
asynchronously by the engine's transfer workers (shared budget with
downloads and sync-folder uploads, `--max-inflight`, default 4,
downloads first). `flush()`/`release()`/`close()` return as soon as the
data is staged locally; `fsync()` blocks the calling process until the
upload completes, so it remains a real durability point. Blocking work
(upload waits, remote-file downloads on open/truncate, remote
delete/rename) runs on helper threads so a slow pCloud connection never
freezes unrelated filesystem operations.

Consequences:

- File-manager copy dialogs finish quickly; the upload continues in the
  background. Queued/in-flight bytes and per-file progress are visible
  via `pcloudrs status`, the `transfers` RPC, and the tray's live
  progress dialog.
- For files over ~64 MiB of un-uploaded data, `write()` is paced to
  the upload rate, so a file manager's copy progress bar tracks the
  real upload. `fsync()` still blocks until the un-uploaded tail is
  committed — for well-behaved copiers that tail is small.
- Writes landing while an upload for the same path is in flight trigger
  a rerun pass that overwrites the just-created remote file; `unlink`,
  `rename`, and `destroy_inode` wait out in-flight uploads first so
  deleted files can't be resurrected.

Uploads use pCloud's chunked session API (`upload_create`/
`upload_write`/`upload_save` — the same mechanism as the official
desktop client), so chunks commit at byte offsets and a dropped
connection can resume via `upload_info` instead of restarting.

For large files the upload starts *while the file is still being
written*: once a staging file exceeds 8 MiB a streaming session opens
and chunks flow continuously. Once more than 64 MiB is staged but not
yet uploaded, `write()` calls are deferred to helper threads and paced
to the upload rate (resuming below 16 MiB), so a file manager's copy
progress bar tracks the real upload instead of local-disk speed. The
kernel's inflight-request window bounds deferred writes, and each
write uses its own fd so deferred writes at distinct offsets can't
corrupt each other. `fsync()`/`flush()`/`release()`/`unlink`/`rename`
commit the session (`upload_save`) and wait only for the un-uploaded
tail rather than the whole file.

## Authentication

- Stored auth token in `data.db` is tried first (survives restarts)
- Password login goes through the JSON API, falling back to the binary
  protocol (`binapi`) which handles 2FA and reports the account's regional
  API host (e.g. `eapi.pcloud.com` for EU accounts) — the region is learned
  automatically and reused on later logins
- 2FA codes can be supplied via `-t`, `PCLOUD_TFA_CODE`, `pcloudrs cmd tfa`,
  or the tray's automatic zenity prompt
- `cmd auth`/`authsave` re-authenticates a running daemon; `authsave`
  persists the password for future restarts

## Tests

Tests cover binapi codec round-trips, fs internals, a mock JSON-API server
covering auth/diff/listfolder/upload/mutations, SQLite remote-index
stress, concurrency/large-payload stress, and `#[ignore]`d live pCloud
smoke tests that read the token from `data.db`.

## License

BSD-3-Clause. Derived from the pcloudcc console client by Anton Titov,
Ivan Stoev, and pCloud.
