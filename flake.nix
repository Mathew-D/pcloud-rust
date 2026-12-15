{
  description = "pcloudrs — Rust pCloud sync client: daemon, FUSE mount, tray + GTK4 frontends";

  inputs.nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";

  outputs =
    { self, nixpkgs }:
    let
      systems = [
        "x86_64-linux"
        "aarch64-linux"
      ];
      forAllSystems = nixpkgs.lib.genAttrs systems;
      eachPkgs = f: forAllSystems (system: f (import nixpkgs { inherit system; }));
    in
    {
      packages = eachPkgs (
        pkgs:
        let
          lib = pkgs.lib;

          src = lib.cleanSourceWith {
            src = ./.;
            filter =
              path: type:
              let
                base = baseNameOf path;
              in
              !(builtins.elem base [
                ".git"
                "target"
                "result"
              ]);
          };
        in
        rec {
          default = pcloudrs;

          # Single package carrying all three binaries: pcloudrs (daemon +
          # CLI), pcloudrs-gui (GTK4 config window), pcloudrs-tray
          # (StatusNotifierItem launcher — the intended entry point).
          pcloudrs = pkgs.rustPlatform.buildRustPackage {
            pname = "pcloudrs";
            version = "0.2.2";
            inherit src;

            cargoLock.lockFile = ./Cargo.lock;

            nativeBuildInputs = with pkgs; [
              pkg-config
              cmake # aws-lc-sys (rustls crypto provider)
              makeWrapper
              wrapGAppsHook4
            ];

            buildInputs = with pkgs; [
              # rustls crypto provider (aws-lc-sys links system AWS-LC)
              aws-lc
              # rusqlite is overridden to link system sqlite, not bundled
              sqlite
              # FUSE: fusermount3 for mounting ~/pCloudDrive
              fuse3
              # GTK settings window and D-Bus StatusNotifierItem tray
              gtk4
              gsettings-desktop-schemas
              dbus
            ];

            # Build all workspace members: pcloudrs, pcloudrs-gui, pcloudrs-tray.
            cargoBuildFlags = [ "--workspace" ];

            doCheck = false; # `cargo test` needs a display for some crates; run manually

            # Prefer NixOS's setuid fusermount3 wrapper over the raw fuse3
            # store binary; zenity provides dialogs and xdg-open opens the mount.
            # wrapGAppsHook4 supplies GTK's runtime environment.
            postInstall = ''
              install -Dm644 pcloudrs.desktop $out/share/applications/pcloudrs.desktop
              substituteInPlace $out/share/applications/pcloudrs.desktop \
                --replace-fail 'Exec=pcloudrs-tray' "Exec=$out/bin/pcloudrs-tray"
              install -Dm644 pcloudrs.svg $out/share/icons/hicolor/scalable/apps/pcloudrs.svg
              install -Dm644 LICENSE $out/share/licenses/pcloudrs/LICENSE

              wrapProgram $out/bin/pcloudrs \
                --prefix PATH : /run/wrappers/bin:${lib.makeBinPath [ pkgs.fuse3 ]}
              wrapProgram $out/bin/pcloudrs-tray \
                --prefix PATH : $out/bin \
                --prefix PATH : ${lib.makeBinPath [ pkgs.zenity pkgs.dbus pkgs.xdg-utils ]}
            '';

            meta = {
              description = "pCloud sync client — daemon, FUSE mount, tray and GUI frontends";
              mainProgram = "pcloudrs-tray";
              license = lib.licenses.bsd3;
              platforms = systems;
            };
          };
        }
      );

      devShells = eachPkgs (
        pkgs:
        let
          hasGuiLibs = with pkgs; [
            pkg-config
            cmake
            dbus
            gtk4
            gsettings-desktop-schemas
            fuse3
            zenity
            xdg-utils
          ];
        in
        {
          default = pkgs.mkShell {
            packages = with pkgs; [
              cargo
              rustc
              rustfmt
              clippy
            ]
            ++ hasGuiLibs;
          };
        }
      );

      # NixOS module: enables the setuid fusermount3 wrapper so
      # unprivileged users can mount the FUSE filesystem.
      nixosModules.default = { config, lib, ... }: {
        imports = [ ];
        programs.fuse.enable = lib.mkDefault true;
      };

      # Home Manager module: optional autostart of the tray (which manages
      # the daemon lifecycle itself).
      homeManagerModules.default = { config, lib, pkgs, ... }: {
        options.services.pcloudrs-tray = {
          enable = lib.mkEnableOption ''pcloudrs tray autostart'';
        };
        config = lib.mkIf config.services.pcloudrs-tray.enable {
          systemd.user.services.pcloudrs-tray = {
            Unit = {
              Description = "pcloudrs tray";
              After = [ "graphical-session.target" ];
              PartOf = [ "graphical-session.target" ];
            };
            Service = {
              ExecStart = "${self.packages.${pkgs.stdenv.hostPlatform.system}.pcloudrs}/bin/pcloudrs-tray";
              Restart = "on-failure";
              RestartSec = 5;
            };
            Install.WantedBy = [ "graphical-session.target" ];
          };
        };
      };
    };
}
