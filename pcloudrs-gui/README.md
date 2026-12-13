# pcloudrs-gui

A GTK4 settings window for pcloudrs. The tray icon
(`pcloudrs-tray`) is the main interface — this window only edits daemon
settings.

## What it does

- Edits mount point, cache size, log level/path, save-password, and
  trusted-device
- Saves to `~/.config/pcloudrs/config.json` (honors `XDG_CONFIG_HOME`)
- Save applies settings the next time the tray spawns `pcloudrs -d`;
  Cancel or closing the window discards edits
- Sign-in (username/password/2FA) is handled by the tray via zenity —
  not here
- Disabling save-password prevents future saves but does not remove a
  password previously stored in the database

Launched from the tray's "Settings…" menu, or directly:

```bash
./target/release/pcloudrs-gui    # workspace build
nix build .#pcloudrs && ./result/bin/pcloudrs-gui
```

The settings window requires a Wayland session; X11 is not supported.

## Build

Built as part of the workspace; GTK4 development libraries and pkg-config
are required (included in `nix develop`):

```bash
cargo build --release --workspace   # → target/release/pcloudrs-gui
```

## License

Same license as the parent pcloudrs project.
