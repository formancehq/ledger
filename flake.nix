{
  description = "A Nix-flake-based Go 1.27 development environment";

  inputs = {
    nixpkgs.url = "https://flakehub.com/f/NixOS/nixpkgs/0.2605";
    nixpkgs-unstable.url = "https://flakehub.com/f/NixOS/nixpkgs/0.1";

    nur = {
      url = "github:nix-community/NUR";
      inputs.nixpkgs.follows = "nixpkgs";
    };
  };

  outputs = { self, nixpkgs, nixpkgs-unstable, nur }:
    let
      supportedSystems = [
        "x86_64-linux"
        "aarch64-linux"
        "aarch64-darwin"
      ];

      # golangci-lint is installed from the sylr/golangci-lint release archives,
      # a fork that carries a newer golang.org/x/tools than upstream v2.16.0:
      # nixpkgs lags behind and the binary must be built with Go 1.27.
      golangciLintVersion = "2.16.0+sylr.1";
      golangciLintPlatforms = {
        "x86_64-linux" = "linux-amd64";
        "aarch64-linux" = "linux-arm64";
        "aarch64-darwin" = "darwin-arm64";
      };
      # From golangci-lint-<version>-checksums.txt in the GitHub release.
      golangciLintHashes = {
        "x86_64-linux" = "458e344cfd6fd6a5f713e5ce911884828730039043c494a7cb67a601cc70d554";
        "aarch64-linux" = "f980336bbc7478e2e1b4e3a33985167e4aad24d62896957430a235f87b168a10";
        "aarch64-darwin" = "e4a09d5cdea5a627a8d99794debe2a1f0502dc2e87ecac8d27410aff6c70060b";
      };
      mkGolangciLint = pkgs: system: pkgs.stdenvNoCC.mkDerivation {
        pname = "golangci-lint";
        version = golangciLintVersion;
        src = pkgs.fetchurl {
          url = "https://github.com/sylr/golangci-lint/releases/download/v${golangciLintVersion}/golangci-lint-${golangciLintVersion}-${golangciLintPlatforms.${system}}.tar.gz";
          sha256 = golangciLintHashes.${system};
        };
        installPhase = ''
          install -Dm755 golangci-lint $out/bin/golangci-lint
        '';
        meta.mainProgram = "golangci-lint";
      };

      # Match the generator that produced platform-ui/packages/sdks/ledger.
      speakeasyVersion = "1.762.0";
      speakeasyPlatforms = {
        "x86_64-linux" = "linux_amd64";
        "aarch64-linux" = "linux_arm64";
        "aarch64-darwin" = "darwin_arm64";
      };
      speakeasyHashes = {
        "x86_64-linux" = "c3c8961186df89f14a7f9971e856c6188394b2b70ececdccf61b39ff46d47e30";
        "aarch64-linux" = "569fc0e2628aee870436292ec2c5ab6bb2854fd3536997f17099b899a61af5a9";
        "aarch64-darwin" = "5f02fc234f3063d4ffa430ae227859fe06f2284096e3dcbffaab4f1fa2b7aa32";
      };

      # Gobra (ETH Zurich Viper Go verifier). Only the JVM jar is extracted from
      # the Gobra-IDE release archive and paired with nixpkgs OpenJDK 21 and Z3;
      # Linux x86_64 is verified directly, while Darwin/aarch64 requires a smoke test.
      gobraIdeVersion = "3.1.2";
      gobraToolsHash = "109czs0lp91kh3v7awynlx999nxgnps9pms8vmm3j3fbs7znxxc9";
      mkGobra = pkgs: pkgs.stdenvNoCC.mkDerivation {
        pname = "gobra";
        version = gobraIdeVersion;
        src = pkgs.fetchurl {
          url = "https://github.com/viperproject/gobra-ide/releases/download/v${gobraIdeVersion}/GobraToolsLinux.zip";
          sha256 = gobraToolsHash;
        };
        nativeBuildInputs = [ pkgs.unzip ];
        dontUnpack = true;
        installPhase = ''
          mkdir -p "$out/share/gobra" "$out/bin"
          unzip -p "$src" server/server.jar > "$out/share/gobra/gobra.jar"
          cat > "$out/bin/gobra" <<EOF
          #!${pkgs.runtimeShell}
          export Z3_EXE="${pkgs.z3}/bin/z3"
          exec "${pkgs.jre_headless}/bin/java" -Xss128m -Xmx2g -cp "$out/share/gobra/gobra.jar" viper.gobra.GobraRunner "\$@"
          EOF
          chmod +x "$out/bin/gobra"
        '';
        meta.mainProgram = "gobra";
      };

      forEachSupportedSystem = f:
        nixpkgs.lib.genAttrs supportedSystems (system:
          let
            pkgs = import nixpkgs {
              inherit system;
              overlays = [ nur.overlays.default ];
              config.allowUnfreePredicate = pkg: builtins.elem (nixpkgs.lib.getName pkg) [
                "acli"
                "acli-unwrapped"
                "goreleaser-pro"
              ];
            };
            pkgs-unstable = import nixpkgs-unstable {
              inherit system;
            };
          in
          f { pkgs = pkgs; pkgs-unstable = pkgs-unstable; system = system; }
        );

    in
    {
      packages = forEachSupportedSystem ({ pkgs, pkgs-unstable, system }: {
        speakeasy = pkgs.stdenv.mkDerivation {
          pname = "speakeasy";
          version = speakeasyVersion;
          src = pkgs.fetchurl {
            url = "https://github.com/speakeasy-api/speakeasy/releases/download/v${speakeasyVersion}/speakeasy_${speakeasyPlatforms.${system}}.zip";
            sha256 = speakeasyHashes.${system};
          };
          nativeBuildInputs = [ pkgs.unzip ];
          dontUnpack = true;
          installPhase = ''
            mkdir -p $out/bin
            unzip $src
            install -m755 speakeasy $out/bin/
          '';
        };
      });

      devShells = forEachSupportedSystem ({ pkgs, pkgs-unstable, system }:
        let
          # Use upstream Go so CI can reuse the stable nixpkgs binary cache.
          go = pkgs.go_1_27;
          golangci-lint = mkGolangciLint pkgs system;

          # Mock generation must understand the root module Go version.
          buildGoModule = pkgs.buildGo127Module;

          # The SDK includes language runtimes; resource plugins are installed
          # on demand at the versions required by the Pulumi program.
          pulumi = pkgs.pulumi-bin.overrideAttrs (old: {
            srcs = builtins.filter (src: pkgs.lib.hasPrefix "pulumi-v" src.name) old.srcs;
            # A single SDK archive already unpacks into the pulumi directory.
            postUnpack = "";
          });

          # Tools invoked by CI jobs. Every CI job downloads this closure on a
          # cold Nix cache, so a tool belongs here only if a workflow step,
          # or a recipe/script a workflow step runs, executes it.
          ciPackages = (with pkgs; [
            go
            ginkgo
            go-jsonnet
            jsonnet-bundler
            jq
            kubernetes-helm
            lychee
            pre-commit # Installed-hook regression tests use the real Git hook runner.
            python314
          ]) ++ (with pkgs-unstable; [
            # scripts/checkprotocolversion classifies service contract breaks.
            buf
            protobuf_34
            (mockgen.override { inherit buildGoModule; })
            protoc-gen-go
            protoc-gen-go-grpc
            protoc-gen-go-vtproto
            just
          ]) ++ [
            golangci-lint
            pkgs.nur.repos.goreleaser.goreleaser-pro
          ];

          # Everyday local tooling on top of the CI set: pre-commit hooks
          # (.envrc), grpcurl, Jira publication and operator
          # envtest.
          localPackages = (with pkgs; [
            acli
            gh
            grpcurl
            trufflehog
            uv
          ]) ++ (with pkgs-unstable; [
            setup-envtest
          ]);

          flakeLockSha = builtins.hashFile "sha256" ./flake.lock;
          flakeNixSha = builtins.hashFile "sha256" ./flake.nix;

          # Heavy or rarely used tools get their own shell so the default and
          # CI shells do not download them on every cold start.
          mkTaskShell = packages: pkgs.mkShell {
            packages = ciPackages ++ packages;
            GOTOOLCHAIN = "local";
            LEDGER_NIX_DEV_SHELL_LOCK_SHA = flakeLockSha;
            LEDGER_NIX_DEV_SHELL_NIX_SHA = flakeNixSha;
          };
        in
        {
          ci = pkgs.mkShell {
            packages = ciPackages;
            GOTOOLCHAIN = "local";
            LEDGER_NIX_DEV_SHELL_LOCK_SHA = flakeLockSha;
            LEDGER_NIX_DEV_SHELL_NIX_SHA = flakeNixSha;
          };

          # Tagged releases generate SPDX files with Syft. Nightly and PR
          # builds use the smaller CI shell and do not generate SBOMs.
          release = mkTaskShell [ pkgs-unstable.syft pkgs-unstable.cosign pkgs.gh ];

          # `just test-sdk-bigint` and tests/sdk contract probes.
          sdk = mkTaskShell [
            pkgs.nodejs_22
            self.packages.${system}.speakeasy
          ];

          # tests/perf Pulumi deployments, k6 load tests and benchstat comparisons.
          # Node executes the workflow's github-script code in offline Go tests.
          perf = mkTaskShell [ pkgs.k6 pulumi pkgs.kubectl pkgs.awscli2 pkgs.docker-client pkgs.nodejs_22 pkgs-unstable.goperf ];

          # API-server admission regressions for the operator, without Docker.
          operator-tests = mkTaskShell [ pkgs-unstable.setup-envtest ];

          # Opt-in code intelligence, outside the default development and CI shells.
          codegraph = pkgs.mkShell {
            packages = [
              pkgs.git
              pkgs.jq
              pkgs-unstable.just
              (pkgs.callPackage ./misc/devenv/codegraph { nodejs = pkgs.nodejs_22; })
            ];
          };

          formal = pkgs.mkShell {
            packages = [
              go
              pkgs-unstable.just
              pkgs.tlaplus
              (mkGobra pkgs)
            ];
            GOTOOLCHAIN = "local";
            LEDGER_FORMAL_SHELL = "1";
          };

          # Three-voter rc.1 binary upgrade in an isolated kind cluster.
          upgrade = pkgs.mkShell {
            packages = ciPackages ++ (with pkgs; [ kyverno-chainsaw kind kubectl docker-client gh grpcurl ]);
            GOTOOLCHAIN = "local";
            LEDGER_UPGRADE_SHELL = "1";
            LEDGER_CHAINSAW_BIN = "${pkgs.kyverno-chainsaw}/bin/chainsaw";
          };

          default = pkgs.mkShell {
            packages = ciPackages ++ localPackages;
            GOTOOLCHAIN = "local";
            LEDGER_GIT_HOOKS_IN_NIX = "1";
            LEDGER_NIX_DEV_SHELL_LOCK_SHA = flakeLockSha;
            LEDGER_NIX_DEV_SHELL_NIX_SHA = flakeNixSha;
          };
        } // pkgs.lib.optionalAttrs (system == "x86_64-linux") {
          # The advisory workflow runs on an x86-64 GitHub-hosted Linux runner.
          proto-review = pkgs.mkShell {
            packages = [
              pkgs.git
              pkgs.jq
              pkgs-unstable.just
              (pkgs.stdenvNoCC.mkDerivation rec {
                pname = "open-code-review";
                version = "1.14.6";
                src = pkgs.fetchurl {
                  url = "https://registry.npmjs.org/@alibaba-group/ocr-linux-x64/-/ocr-linux-x64-${version}.tgz";
                  hash = "sha256-bjt7AUXava66V0SjPkgh5zNJx+rDU4bTWK3qyCt5LFM=";
                };
                installPhase = ''
                  install -Dm755 bin/opencodereview "$out/bin/ocr"
                '';
              })
            ];
          };
        }
      );
    };
}
