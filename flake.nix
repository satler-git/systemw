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
      systems = [
        "x86_64-linux"
        "aarch64-linux"
      ];
      eachSystem = nixpkgs.lib.genAttrs systems;
    in
    {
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
    };
}
