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
cargo test -- --ignored             # + live pCloud API smoke tests
```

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
```

Data lives in `~/.pcloud/` (`data.db`, `debug.log`, `prpc.sock`) — the same
locations the original C client used, so an existing `data.db` is reused
as-is.

## Authentication

- Stored auth token in `data.db` is tried first (survives restarts)
- Password login goes through the JSON API, falling back to the binary
  protocol (`binapi`) which handles region relocation and 2FA
- 2FA codes can be supplied via `-t`, `PCLOUD_TFA_CODE`, `pcloudrs cmd tfa`,
  or the tray's automatic zenity prompt
- `cmd auth`/`authsave` re-authenticates a running daemon; `authsave`
  persists the password for future restarts

## Tests

Tests cover binapi codec round-trips, fs internals, a mock JSON-API server
covering auth/diff/listfolder/upload/mutations, SQLite remote-index
stress, concurrency/large-payload stress, and `#[ignore]`d live pCloud
smoke tests that read the token from `data.db`.

The isolated staged-copy FUSE test uses a mock API and requires permission to
mount FUSE: `cargo test --test fuse_copy -- --ignored`.

## License

BSD-3-Clause. Derived from the pcloudcc console client by Anton Titov,
Ivan Stoev, and pCloud.
