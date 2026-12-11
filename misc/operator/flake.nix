{
  description = "Ledger Operator development environment";

  inputs = {
    nixpkgs.url = "https://flakehub.com/f/NixOS/nixpkgs/0.2605";
    nixpkgs-unstable.url = "https://flakehub.com/f/NixOS/nixpkgs/0.1";
  };

  outputs = { self, nixpkgs, nixpkgs-unstable }:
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

      forEachSupportedSystem = f:
        nixpkgs.lib.genAttrs supportedSystems (system:
          let
            pkgs = import nixpkgs {
              inherit system;
            };
            pkgs-unstable = import nixpkgs-unstable {
              inherit system;
            };
          in
          f { pkgs = pkgs; pkgs-unstable = pkgs-unstable; system = system; }
        );
    in
    {
      devShells = forEachSupportedSystem ({ pkgs, pkgs-unstable, system }:
        let
          # Use upstream Go to reuse the binary cache.
          go = pkgs.go_1_27;
          golangci-lint = mkGolangciLint pkgs system;

          stablePackages = with pkgs; [
            go
            gotools
            just
            helm-docs
            kubernetes-helm
            kind
          ];
        in
        {
          default = pkgs.mkShell {
            packages = stablePackages ++ [ golangci-lint ];
            GOTOOLCHAIN = "local";

            shellHook = ''
              export GOROOT="${go}/share/go"
              export PATH="$(go env GOPATH)/bin:$PATH"
            '';
          };
        }
      );
    };
}
