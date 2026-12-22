{
  description = "systemw — personal distributed WASM runtime (design, formal models, workspace)";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    fenix = {
      url = "github:nix-community/fenix";
      inputs.nixpkgs.follows = "nixpkgs";
    };
  };

  outputs =
    {
      self,
      nixpkgs,
      fenix,
    }:
    let
      lib = nixpkgs.lib;
      systems = [
        "x86_64-linux"
        "aarch64-linux"
      ];
      eachSystem = lib.genAttrs systems;

      # Git dependency pinned in Cargo.lock (the Harmion workspace). All
      # harmion-* crates share this revision, so one output hash covers them.
      harmionOutputHashes = {
        "harmion-client-0.2.2" = "sha256-dcLqZN4RuOF7dUiAuDE2IVm2UAJN2Dvp8gN2hz+yIpI=";
      };

      mkSystemw =
        system:
        let
          pkgs = nixpkgs.legacyPackages.${system};
          fenixPkgs = fenix.packages.${system};
          rust = fenixPkgs.stable.withComponents [
            "cargo"
            "rustc"
          ];
        in
        pkgs.rustPlatform.buildRustPackage {
          pname = "systemw";
          version = "0.1.0";
          src = ./.;

          cargoLock = {
            lockFile = ./Cargo.lock;
            outputHashes = harmionOutputHashes;
          };

          rustc = rust;
          cargo = rust;

          nativeBuildInputs = [
            pkgs.pkg-config
            pkgs.cmake
          ];
          buildInputs = [
            pkgs.sqlite
            # iroh-blobs pulls in zstd-sys, which probes pkg-config when
            # pkg-config is available in the build environment.
            pkgs.zstd
          ];

          # Build both workspace binaries in one derivation; the two packages
          # below expose each binary separately without compiling twice.
          cargoBuildFlags = [
            "--bin"
            "systemwd"
            "--bin"
            "systemw"
          ];

          # The workspace test suite is run through CI, not while packaging.
          doCheck = false;

          installPhase = ''
            runHook preInstall
            target_dir="target/${pkgs.stdenv.targetPlatform.rust.cargoShortTarget}/release"
            install -Dm755 "$target_dir/systemwd" $out/bin/systemwd
            install -Dm755 "$target_dir/systemw" $out/bin/systemw
            runHook postInstall
          '';

          meta = {
            description = "systemw node daemon and CLI";
            license = lib.licenses.mit;
            mainProgram = "systemw";
            platforms = lib.platforms.linux;
          };
        };

      nixosModule =
        {
          config,
          lib,
          pkgs,
          ...
        }:
        let
          cfg = config.services.systemw;
          system = pkgs.stdenv.hostPlatform.system;

          nodeId = if cfg.nodeId != null then cfg.nodeId else config.networking.hostName;

          clusterArgs =
            lib.optionals cfg.cluster.enable [
              "--cluster-listen"
              cfg.cluster.listen
            ]
            ++ lib.optional cfg.cluster.bootstrap "--cluster-bootstrap"
            ++ lib.optional (cfg.cluster.join != null) "--cluster-join ${cfg.cluster.join}"
            ++ lib.concatMap (peer: [
              "--cluster-peer"
              peer
            ]) cfg.cluster.peers
            ++ lib.optional cfg.cluster.n0 "--cluster-n0";

          # systemd's StateDirectory/RuntimeDirectory are relative to /var/lib
          # and /run. Derive them when the configured paths live there, and
          # otherwise rely on ReadWritePaths plus a pre-existing directory.
          stateDirectory =
            if lib.hasPrefix "/var/lib/" cfg.dataDir then
              lib.removeSuffix "/" (lib.removePrefix "/var/lib/" cfg.dataDir)
            else
              null;
          runtimeDirectory =
            if lib.hasPrefix "/run/" cfg.controlSocket then
              lib.removeSuffix "/" (lib.removePrefix "/run/" (builtins.dirOf cfg.controlSocket))
            else
              null;
        in
        {
          options.services.systemw = {
            enable = lib.mkEnableOption "the systemw node daemon (systemwd)";

            package = lib.mkOption {
              type = lib.types.package;
              default = self.packages.${system}.systemwd;
              defaultText = lib.literalExpression "self.packages.${system}.systemwd";
              description = "The systemwd package to run.";
            };

            user = lib.mkOption {
              type = lib.types.str;
              default = "systemw";
              description = ''
                User the daemon runs as. The management control socket only
                accepts connections from the same UID, so the `systemw` CLI must
                run as this user too.
              '';
            };

            group = lib.mkOption {
              type = lib.types.str;
              default = "systemw";
              description = "Group the daemon runs as.";
            };

            dataDir = lib.mkOption {
              type = lib.types.path;
              default = "/var/lib/systemw";
              description = "Directory for the SQLite store, node state, and cluster state.";
            };

            nodeId = lib.mkOption {
              type = lib.types.nullOr lib.types.str;
              default = null;
              description = "Node identifier. Defaults to `networking.hostName`.";
            };

            controlSocket = lib.mkOption {
              type = lib.types.path;
              default = "/run/systemw/control.sock";
              description = "Management API Unix socket path.";
            };

            surfaceAddr = lib.mkOption {
              type = lib.types.str;
              default = "127.0.0.1:47821";
              description = "Loopback address for the local Surface HTTP listener.";
            };

            environment = lib.mkOption {
              type = lib.types.attrsOf lib.types.str;
              default = { };
              description = "Extra environment variables for the daemon (for example `RUST_LOG`).";
            };

            environmentFile = lib.mkOption {
              type = lib.types.nullOr lib.types.path;
              default = null;
              description = "Optional systemd EnvironmentFile for the daemon.";
            };

            extraArgs = lib.mkOption {
              type = lib.types.listOf lib.types.str;
              default = [ ];
              description = "Additional command-line arguments passed to systemwd.";
            };

            cluster = {
              enable = lib.mkEnableOption "the Phase 3 cluster control plane (Iroh/OpenRaft)";

              bootstrap = lib.mkOption {
                type = lib.types.bool;
                default = false;
                description = "Bootstrap a new single-node cluster (or resume an existing one).";
              };

              join = lib.mkOption {
                type = lib.types.nullOr lib.types.str;
                default = null;
                description = "Join an existing cluster through this leader node id.";
              };

              peers = lib.mkOption {
                type = lib.types.listOf lib.types.str;
                default = [ ];
                description = "Static peers as `<node-id>=<endpoint-id>[@addr1,addr2]`.";
              };

              listen = lib.mkOption {
                type = lib.types.str;
                default = "0.0.0.0:0";
                description = "Cluster Iroh listen address.";
              };

              n0 = lib.mkOption {
                type = lib.types.bool;
                default = false;
                description = "Use n0 relay/discovery defaults instead of direct-only Iroh.";
              };
            };
          };

          config = lib.mkIf cfg.enable {
            assertions = [
              {
                assertion =
                  !cfg.cluster.enable
                  || cfg.cluster.bootstrap
                  || cfg.cluster.join != null
                  || cfg.cluster.peers != [ ];
                message = "services.systemw.cluster.enable requires bootstrap, join, or peers to be set.";
              }
            ];

            users.users = lib.mkIf (cfg.user == "systemw") {
              systemw = {
                isSystemUser = true;
                group = cfg.group;
                home = cfg.dataDir;
                description = "systemw node daemon";
              };
            };

            users.groups = lib.mkIf (cfg.group == "systemw") {
              systemw = { };
            };

            systemd.services.systemwd = {
              description = "systemw node daemon";
              documentation = [ "https://github.com/satler-git/systemw" ];
              after = [ "network-online.target" ];
              wants = [ "network-online.target" ];
              wantedBy = [ "multi-user.target" ];

              environment = cfg.environment // {
                SYSTEMW_CONTROL_SOCKET = cfg.controlSocket;
              };

              serviceConfig = {
                Type = "simple";
                User = cfg.user;
                Group = cfg.group;

                ExecStart = lib.concatStringsSep " " (
                  [
                    "${cfg.package}/bin/systemwd"
                    "--data-dir"
                    cfg.dataDir
                    "--node-id"
                    nodeId
                    "--control-socket"
                    cfg.controlSocket
                    "--surface-addr"
                    cfg.surfaceAddr
                  ]
                  ++ clusterArgs
                  ++ cfg.extraArgs
                );

                EnvironmentFile = lib.optional (cfg.environmentFile != null) cfg.environmentFile;

                Restart = "on-failure";
                RestartSec = 5;
                KillSignal = "SIGTERM";
                # Must cover the daemon's graceful handoff + leave budget
                # (--shutdown-budget-secs, default 20s) with some slack.
                TimeoutStopSec = 60;

                LimitNOFILE = 65536;

                NoNewPrivileges = true;
                PrivateTmp = true;
                ProtectSystem = "strict";
                ProtectKernelTunables = true;
                ProtectKernelModules = true;
                ProtectControlGroups = true;
                RestrictSUIDSGID = true;
                LockPersonality = true;
                RestrictAddressFamilies = [
                  "AF_UNIX"
                  "AF_INET"
                  "AF_INET6"
                ];
                # NOTE: MemoryDenyWriteExecute must stay off: Wasmtime's JIT
                # needs writable+executable mappings.
              }
              // lib.optionalAttrs (stateDirectory != null) {
                StateDirectory = stateDirectory;
                StateDirectoryMode = "0700";
              }
              // lib.optionalAttrs (stateDirectory == null) {
                # A custom dataDir outside /var/lib is not managed by
                # StateDirectory; it must already exist and be writable by
                # the daemon user.
                ReadWritePaths = [ cfg.dataDir ];
              }
              // lib.optionalAttrs (runtimeDirectory != null) {
                RuntimeDirectory = runtimeDirectory;
                RuntimeDirectoryMode = "0700";
              };
            };
          };
        };

      homeModule =
        {
          config,
          lib,
          pkgs,
          ...
        }:
        let
          cfg = config.services.systemw;
          system = pkgs.stdenv.hostPlatform.system;

          nodeId = if cfg.nodeId != null then cfg.nodeId else config.home.username;

          clusterArgs =
            lib.optionals cfg.cluster.enable [
              "--cluster-listen"
              cfg.cluster.listen
            ]
            ++ lib.optional cfg.cluster.bootstrap "--cluster-bootstrap"
            ++ lib.optional (cfg.cluster.join != null) "--cluster-join ${cfg.cluster.join}"
            ++ lib.concatMap (peer: [
              "--cluster-peer"
              peer
            ]) cfg.cluster.peers
            ++ lib.optional cfg.cluster.n0 "--cluster-n0";
        in
        {
          options.services.systemw = {
            enable = lib.mkEnableOption "the systemw node daemon (systemwd) as a user service";

            package = lib.mkOption {
              type = lib.types.package;
              default = self.packages.${system}.systemw;
              defaultText = lib.literalExpression "self.packages.${system}.systemw";
              description = "The systemw package (CLI and systemwd) to run.";
            };

            installPackage = lib.mkOption {
              type = lib.types.bool;
              default = true;
              description = "Add the systemw package (CLI + daemon) to `home.packages`.";
            };

            dataDir = lib.mkOption {
              type = lib.types.path;
              default = "${config.xdg.stateHome}/systemw";
              defaultText = lib.literalExpression ''"''${config.xdg.stateHome}/systemw"'';
              description = "Directory for the SQLite store, node state, and cluster state.";
            };

            nodeId = lib.mkOption {
              type = lib.types.nullOr lib.types.str;
              default = null;
              description = "Node identifier. Defaults to `home.username`.";
            };

            controlSocket = lib.mkOption {
              type = lib.types.nullOr lib.types.str;
              default = null;
              description = ''
                Management API Unix socket path. When null, systemwd uses
                `$XDG_RUNTIME_DIR/systemw/control.sock`, which is also the CLI
                default.
              '';
            };

            surfaceAddr = lib.mkOption {
              type = lib.types.str;
              default = "127.0.0.1:47821";
              description = "Loopback address for the local Surface HTTP listener.";
            };

            environment = lib.mkOption {
              type = lib.types.attrsOf lib.types.str;
              default = { };
              description = "Extra environment variables for the daemon (for example `RUST_LOG`).";
            };

            environmentFile = lib.mkOption {
              type = lib.types.nullOr lib.types.path;
              default = null;
              description = "Optional systemd EnvironmentFile for the daemon.";
            };

            extraArgs = lib.mkOption {
              type = lib.types.listOf lib.types.str;
              default = [ ];
              description = "Additional command-line arguments passed to systemwd.";
            };

            cluster = {
              enable = lib.mkEnableOption "the Phase 3 cluster control plane (Iroh/OpenRaft)";

              bootstrap = lib.mkOption {
                type = lib.types.bool;
                default = false;
                description = "Bootstrap a new single-node cluster (or resume an existing one).";
              };

              join = lib.mkOption {
                type = lib.types.nullOr lib.types.str;
                default = null;
                description = "Join an existing cluster through this leader node id.";
              };

              peers = lib.mkOption {
                type = lib.types.listOf lib.types.str;
                default = [ ];
                description = "Static peers as `<node-id>=<endpoint-id>[@addr1,addr2]`.";
              };

              listen = lib.mkOption {
                type = lib.types.str;
                default = "0.0.0.0:0";
                description = "Cluster Iroh listen address.";
              };

              n0 = lib.mkOption {
                type = lib.types.bool;
                default = false;
                description = "Use n0 relay/discovery defaults instead of direct-only Iroh.";
              };
            };
          };

          config = lib.mkIf cfg.enable {
            assertions = [
              {
                assertion =
                  !cfg.cluster.enable
                  || cfg.cluster.bootstrap
                  || cfg.cluster.join != null
                  || cfg.cluster.peers != [ ];
                message = "services.systemw.cluster.enable requires bootstrap, join, or peers to be set.";
              }
            ];

            home.packages = lib.optional cfg.installPackage cfg.package;

            home.sessionVariables = lib.mkIf (cfg.controlSocket != null) {
              SYSTEMW_CONTROL_SOCKET = cfg.controlSocket;
            };

            systemd.user.services.systemwd = {
              Unit = {
                Description = "systemw node daemon";
                Documentation = [ "https://github.com/satler-git/systemw" ];
                After = [ "network-online.target" ];
                Wants = [ "network-online.target" ];
              };

              Install = {
                WantedBy = [ "default.target" ];
              };

              Service = {
                ExecStart = lib.concatStringsSep " " (
                  [
                    "${cfg.package}/bin/systemwd"
                    "--data-dir"
                    cfg.dataDir
                    "--node-id"
                    nodeId
                    "--surface-addr"
                    cfg.surfaceAddr
                  ]
                  ++ lib.optional (cfg.controlSocket != null) "--control-socket ${cfg.controlSocket}"
                  ++ clusterArgs
                  ++ cfg.extraArgs
                );

                Environment = lib.mapAttrsToList (name: value: "${name}=${value}") cfg.environment;
                EnvironmentFile = lib.optional (cfg.environmentFile != null) cfg.environmentFile;

                Restart = "on-failure";
                RestartSec = 5;
                KillSignal = "SIGTERM";
                TimeoutStopSec = 60;
                LimitNOFILE = 65536;
              };
            };
          };
        };
    in
    {
      packages = eachSystem (
        system:
        let
          combined = mkSystemw system;
          pkgs = nixpkgs.legacyPackages.${system};
        in
        {
          systemw = combined;
          systemwd =
            pkgs.runCommandLocal "systemwd-${combined.version}"
              {
                inherit (combined) version;
                meta = combined.meta // {
                  mainProgram = "systemwd";
                };
              }
              ''
                mkdir -p $out/bin
                ln -s ${combined}/bin/systemwd $out/bin/systemwd
              '';
          default = combined;
        }
      );

      devShells = eachSystem (
        system:
        let
          pkgs = nixpkgs.legacyPackages.${system};
          fenixPkgs = fenix.packages.${system};
          rust = fenixPkgs.combine [
            (fenixPkgs.stable.withComponents [
              "cargo"
              "rustc"
              "rustfmt"
              "clippy"
              "rust-src"
            ])
            # Guest components are built for WASI preview 2 / preview 3.
            fenixPkgs.targets.wasm32-wasip2.stable.rust-std
            fenixPkgs.targets.wasm32-wasip3.stable.rust-std
            # Host-side cross checks for the Phase 4 Android target.
            fenixPkgs.targets.aarch64-linux-android.stable.rust-std
          ];
          tlaplus = pkgs.tlaplus;
        in
        {
          default = pkgs.mkShell {
            packages = [
              rust
              # Wasmtime / rusqlite / ring build scripts require a C toolchain.
              pkgs.stdenv.cc
              pkgs.pkg-config
              pkgs.cmake
              pkgs.rustPlatform.bindgenHook
              # Host dependency: local store inspection and FTS.
              pkgs.sqlite
              # Wasm tooling and static validation.
              pkgs.wasm-tools
              # Formal verification (TLA+/TLC).
              pkgs.jdk
              tlaplus
              # Scripts and ad-hoc tooling.
              pkgs.python3
              pkgs.git
            ];

            shellHook = ''
              echo "systemw dev shell"
              echo "  rustc:  $(rustc --version)"
              echo "  cargo:  $(cargo --version)"
              echo "  tlc:    $(command -v tlc || command -v tla2tools || echo 'tla2tools.jar in NIX_STORE')"
              echo "  wasm:   $(rustc --print target-list | grep -c '^wasm32-wasi') wasi targets listed"
            '';
          };

          # Phase 4 (Android): JDK + NDK + Android Rust targets.
          android =
            let
              androidPkgs = import nixpkgs {
                inherit system;
                config.allowUnfree = true;
              };
              androidSdk = (androidPkgs.androidenv.override { licenseAccepted = true; }).composeAndroidPackages {
                platformVersions = [ "37.2" ];
                buildToolsVersions = [ "37.0.0" ];
                includeNDK = true;
                ndkVersions = [ "30.0.16248370" ];
                includeSources = false;
                includeEmulator = true;
                includeSystemImages = true;
                systemImageTypes = [ "google_apis" ];
                abiVersions = [ "x86_64" ];
                cmdLineToolsVersion = "latest";
              };
              androidRust = fenixPkgs.combine [
                (fenixPkgs.stable.withComponents [
                  "cargo"
                  "rustc"
                  "rustfmt"
                  "clippy"
                  "rust-src"
                ])
                fenixPkgs.targets.aarch64-linux-android.stable.rust-std
                fenixPkgs.targets.armv7-linux-androideabi.stable.rust-std
                fenixPkgs.targets.x86_64-linux-android.stable.rust-std
              ];
            in
            androidPkgs.mkShell {
              packages = [
                androidRust
                androidSdk
                androidPkgs.jdk
                androidPkgs.gradle
                androidPkgs.kotlin
                androidPkgs.pkg-config
                androidPkgs.sqlite
                androidPkgs.python3
              ];
              ANDROID_HOME = "${androidSdk}/libexec/android-sdk";
              ANDROID_NDK_ROOT = "${androidSdk}/libexec/android-sdk/ndk/30.0.16248370";
              NDK_HOME = "${androidSdk}/libexec/android-sdk/ndk/30.0.16248370";
              shellHook = ''
                echo "systemw android dev shell"
                echo "  rustc: $(rustc --version)"
                echo "  ANDROID_HOME=$ANDROID_HOME"
              '';
            };
        }
      );

      formatter = eachSystem (system: nixpkgs.legacyPackages.${system}.nixfmt);

      nixosModules = {
        systemw = nixosModule;
        default = nixosModule;
      };

      homeModules = {
        systemw = homeModule;
        default = homeModule;
      };
    };
}
