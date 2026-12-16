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

      # golangci-lint is installed from the upstream GitHub release archives:
      # nixpkgs lags behind and the binary must be built with Go 1.27.
      golangciLintVersion = "2.16.0";
      golangciLintPlatforms = {
        "x86_64-linux" = "linux-amd64";
        "aarch64-linux" = "linux-arm64";
        "aarch64-darwin" = "darwin-arm64";
      };
      # From golangci-lint-<version>-checksums.txt in the GitHub release.
      golangciLintHashes = {
        "x86_64-linux" = "9bb2f6f4a1d527a30f4dbf185efcb6435e86578f3bef62eb0a476467ca15e758";
        "aarch64-linux" = "528fd13315d32c624407cbd1f8e0193cbb469c3911ff5c998fbc5a40091e1066";
        "aarch64-darwin" = "8f3104e0d219eab74e020263cc3b7a19f5b8868bbf4778ccce2eaaa86bfe5bcf";
      };
      mkGolangciLint = pkgs: system: pkgs.stdenvNoCC.mkDerivation {
        pname = "golangci-lint";
        version = golangciLintVersion;
        src = pkgs.fetchurl {
          url = "https://github.com/golangci/golangci-lint/releases/download/v${golangciLintVersion}/golangci-lint-${golangciLintVersion}-${golangciLintPlatforms.${system}}.tar.gz";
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
