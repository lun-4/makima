{
  description = "Makima - AI coding agent";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    crane.url = "github:ipetkov/crane";
    rust-overlay.url = "github:oxalica/rust-overlay";
    rust-overlay.inputs.nixpkgs.follows = "nixpkgs";
  };

  outputs =
    {
      nixpkgs,
      crane,
      rust-overlay,
      ...
    }:
    let
      lib = nixpkgs.lib;
      cargoToml = fromTOML (builtins.readFile ./Cargo.toml);
      packageName = cargoToml.package.name;
      version = cargoToml.workspace.package.version;
      systems = [
        "x86_64-linux"
        "aarch64-linux"
        "x86_64-darwin"
        "aarch64-darwin"
      ];
      forEachSystem =
        f:
        lib.genAttrs systems (
          system:
          f system (
            import nixpkgs {
              inherit system;
              overlays = [ (import rust-overlay) ];
            }
          )
        );

      mkCraneLib =
        pkgs:
        let
          rustToolchain = pkgs.rust-bin.stable."1.98.1".default.override {
            extensions = [
              "rust-src"
              "rust-analyzer"
            ];
            targets = [ "wasm32-unknown-unknown" ];
          };
        in
        (crane.mkLib pkgs).overrideToolchain rustToolchain;

      mkWorkspaceSrc =
        craneLib:
        lib.cleanSourceWith {
          filter =
            path: type:
            (craneLib.filterCargoSources path type)
            || (builtins.match ".*/plugins/.*" path != null)
            || (builtins.match ".*/prompts/.*" path != null)
            || (builtins.match ".*/themes/.*" path != null)
            || (builtins.match ".*/words/.*" path != null)
            || (builtins.match ".*/luau-check/.*" path != null)
            || (builtins.match ".*/ukai-core-wasm/.*" path != null)
            || (builtins.match ".*/ukai-web/.*" path != null)
            || (lib.hasSuffix ".lua" path)
            || (lib.hasSuffix ".luau" path);
          src = lib.cleanSource ./.;
        };

      # The program has to be of the version that ukai-web/net uses. After an update of
      # that one, both builds fail with the new hashes to paste here.
      mkWasmBindgen =
        pkgs:
        let
          locked = fromTOML (builtins.readFile ./ukai-web/net/Cargo.lock);
          version = (lib.findFirst (p: p.name == "wasm-bindgen") null locked.package).version;
          src = pkgs.fetchCrate {
            pname = "wasm-bindgen-cli";
            inherit version;
            hash = "sha256-9Og1O/6/VC3sc5hBjoIWBErmLW2UHGMsTQO+6+m/dng=";
          };
        in
        pkgs.buildWasmBindgenCli {
          inherit src;
          cargoDeps = pkgs.rustPlatform.fetchCargoVendor {
            inherit src version;
            pname = "wasm-bindgen-cli";
            hash = "sha256-j81sUf1m5yXU4FJfGj7GV+hdqVCV8mRmNb0QIsMCjqw=";
          };
        };

      mkWebTools = pkgs: [
        pkgs.binaryen
        pkgs.llvmPackages.clang-unwrapped
        pkgs.llvmPackages.llvm
        pkgs.nodejs
        (mkWasmBindgen pkgs)
      ];

      # What `just web-all` leaves in ukai-web/dist.
      mkWebClient =
        pkgs: craneLib:
        let
          inherit (lib) fileset;
          net = pkgs.stdenv.mkDerivation {
            pname = "ukai-web-net";
            inherit version;
            src = fileset.toSource {
              root = ./ukai-web;
              fileset = fileset.unions [
                ./ukai-web/net
                ./ukai-web/app/pack.mjs
                ./ukai-web/app/src/net.d.ts
              ];
            };
            cargoVendorDir = craneLib.vendorCargoDeps { cargoLock = ./ukai-web/net/Cargo.lock; };
            nativeBuildInputs = [
              craneLib.cargo
              craneLib.configureCargoCommonVarsHook
              craneLib.configureCargoVendoredDepsHook
            ]
            ++ mkWebTools pkgs;
            buildPhase = "bash net/build.sh";
            installPhase = "cp -r dist $out";
          };
          core = pkgs.stdenv.mkDerivation {
            pname = "ukai-core-wasm";
            inherit version;
            src = fileset.toSource {
              root = ./.;
              # What `core` in pack.mjs lists.
              fileset = fileset.unions (
                [
                  ./Cargo.toml
                  ./ukai-core-wasm
                  ./ukai-web/app/pack.mjs
                ]
                ++
                  lib.concatMap
                    (crate: [
                      (crate + "/Cargo.toml")
                      (crate + "/src")
                    ])
                    [
                      ./makima-client
                      ./makima-domain
                      ./makima-json
                      ./makima-protocol
                      ./ukai-core
                      ./ukai-directory
                      ./ukai-protocol
                    ]
              );
            };
            cargoVendorDir = craneLib.vendorCargoDeps { cargoLock = ./ukai-core-wasm/Cargo.lock; };
            nativeBuildInputs = [
              craneLib.cargo
              craneLib.configureCargoCommonVarsHook
              craneLib.configureCargoVendoredDepsHook
            ]
            ++ mkWebTools pkgs;
            buildPhase = "bash ukai-core-wasm/build.sh";
            installPhase = "cp -r ukai-web/dist $out";
          };
        in
        pkgs.buildNpmPackage {
          pname = "ukai-web";
          inherit version;
          src = fileset.toSource {
            root = ./ukai-web;
            fileset = ./ukai-web/app;
          };
          sourceRoot = "source/app";
          postUnpack = "chmod u+w source";
          # The lock file has the hash of every package.
          npmDeps = pkgs.importNpmLock { npmRoot = ./ukai-web/app; };
          npmConfigHook = pkgs.importNpmLock.npmConfigHook;
          # Scripts expect dist/ next to app/.
          installPhase = ''
            cp -r ../dist $out
            cp ${core}/* ${net}/* $out/
          '';
        };

      cargoLockParsed = builtins.fromTOML (builtins.readFile ./Cargo.lock);

      # Exact Cargo.lock source strings (with fragment) of all git deps
      gitDepSources = lib.unique (
        builtins.filter (lib.hasPrefix "git+") (map (p: p.source or "") cargoLockParsed.package)
      );

      # Fixed-output fetches for git deps: cold evals skip full-history
      # builtins.fetchGit clones, and CI gets substitutable cache hits instead.
      # Keys embed the dep's tag/rev and locked commit, so a dep bump changes
      # the key itself: replace the old key with the new Cargo.lock source
      # string, set the hash to "", rebuild, and paste the hash from the error.
      # The `git-dep-hashes` CI check names both the key to add and the stale
      # key to remove.
      #
      # Two failure modes:
      # - Missing key (dep bumped, flake not yet updated): crane falls back
      #   to fetchGit with an eval warning. Nothing breaks; cold evals are
      #   just slower until the key and its hash are added.
      # - Wrong hash for an existing key: the build fails with a hash
      #   mismatch that prints the real hash. This is both the recovery
      #   path for updates and a hard stop if pinned content ever changes.
      gitDepHashes = {
        "git+https://github.com/crossterm-rs/crossterm?rev=94ed7154e35d24a2f643c61760e1eb05b8ca9e63#94ed7154e35d24a2f643c61760e1eb05b8ca9e63" =
          "sha256-r2Xsxw8+eqESsJKaax5pb/rIWshkoqi5E81Dkh8snZ8=";
        "git+https://github.com/tontinton/syntect?rev=01df275f6f25da670e5ba5b7128cb89d03795119#01df275f6f25da670e5ba5b7128cb89d03795119" =
          "sha256-ZszhXL+Bd0zZGOfOodvP4z6dLD3jJr3pO07riwFUC70=";
      };

      missingGitDepHashes = builtins.filter (s: !(builtins.hasAttr s gitDepHashes)) gitDepSources;

      staleGitDepHashes = builtins.filter (k: !(builtins.elem k gitDepSources)) (
        builtins.attrNames gitDepHashes
      );

      gitDepHashDrift =
        lib.optionalString (missingGitDepHashes != [ ]) ''
          missing entries (add with hash "", rebuild, paste the hash from the error):
            ${lib.concatStringsSep "\n  " missingGitDepHashes}
        ''
        + lib.optionalString (staleGitDepHashes != [ ]) ''
          stale entries (remove):
            ${lib.concatStringsSep "\n  " staleGitDepHashes}
        '';
    in
    {
      packages = forEachSystem (
        system: pkgs:
        let
          craneLib = mkCraneLib pkgs;
          workspaceSrc = mkWorkspaceSrc craneLib;

          webClient = mkWebClient pkgs craneLib;

          cargoVendorDir = craneLib.vendorCargoDeps {
            src = workspaceSrc;
            outputHashes = gitDepHashes;
          };

          commonArgs = {
            nativeBuildInputs = with pkgs; [
              pkg-config
              python3
            ];
            buildInputs = with pkgs; [
              stdenv.cc.cc.lib
            ];
            inherit cargoVendorDir version;
            src = workspaceSrc;
          };

          # crane's cargoWithProfile turns CARGO_PROFILE into `--profile <name>`
          # for both buildDepsOnly and buildPackage.
          mkPackage =
            profile:
            let
              args = commonArgs // {
                CARGO_PROFILE = profile;
              };
            in
            craneLib.buildPackage (
              args
              // {
                pname = packageName;
                cargoArtifacts = craneLib.buildDepsOnly (
                  args
                  // {
                    pname = "${packageName}-deps";
                  }
                );
                cargoExtraArgs = "--package ${packageName}";
                UKAI_WEB_DIST = webClient;
                doCheck = false;
                postInstall = "ln -s makima $out/bin/ukai";
              }
            );
        in
        {
          default = mkPackage "release-lto";
          # Thin LTO, so CI checks the flake builds without the fat LTO link.
          ci = mkPackage "release";
          ukai-web = webClient;
        }
      );

      checks = forEachSystem (
        system: pkgs: {
          git-dep-hashes =
            if missingGitDepHashes == [ ] && staleGitDepHashes == [ ] then
              pkgs.runCommandLocal "git-dep-hashes" { } "touch $out"
            else
              builtins.throw ''
                flake.nix gitDepHashes is out of sync with Cargo.lock git sources:
                ${gitDepHashDrift}'';
          fmt =
            pkgs.runCommandLocal "check-nix-format"
              {
                nativeBuildInputs = [ pkgs.nixfmt ];
                src = lib.cleanSource ./.;
              }
              ''
                find "$src" -name '*.nix' -type f -exec nixfmt --check {} +
                touch $out
              '';
        }
      );

      devShells = forEachSystem (
        _: pkgs:
        let
          craneLib = mkCraneLib pkgs;
          certs = "${pkgs.cacert}/etc/ssl/certs/ca-bundle.crt";
        in
        {
          default = craneLib.devShell {
            packages =
              with pkgs;
              [
                cargo-machete
                cargo-nextest
                git
                just
                pkg-config
                python3
                ripgrep
                ruff
                stylua
                ty
              ]
              ++ mkWebTools pkgs;

            SSL_CERT_FILE = certs;
            NIX_SSL_CERT_FILE = certs;

            LD_LIBRARY_PATH = pkgs.lib.makeLibraryPath [
              pkgs.stdenv.cc.cc.lib
            ];
          };
        }
      );

      formatter = forEachSystem (_: pkgs: pkgs.nixfmt);
    };
}
