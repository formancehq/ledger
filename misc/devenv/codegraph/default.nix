{ lib, stdenvNoCC, fetchurl, autoPatchelfHook, stdenv, makeWrapper, nodejs }:

let
  version = "1.6.7";
  # Archive checksums from the upstream GitHub release.
  platforms = {
    x86_64-linux = {
      name = "linux-x64";
      sha256 = "55910bef8053997c5ffd0224e87d6543a498f0ad7ac320458fb33df662217a16";
    };
    aarch64-linux = {
      name = "linux-arm64";
      sha256 = "bc1628a1c1aed58db08976fcbf7f297c9a166b6a112c09ca08c588549c4e4dec";
    };
    aarch64-darwin = {
      name = "darwin-arm64";
      sha256 = "76ed0835ec605ee7c3542325c33af358e53f75db9280eae1eea6636f62f7542e";
    };
  };
  platform = platforms.${stdenvNoCC.hostPlatform.system};
  licenseFile = fetchurl {
    url = "https://raw.githubusercontent.com/colbymchenry/codegraph/v${version}/LICENSE";
    hash = "sha256-5tmPmMZmvr4GWsJJKgoZIyzDGNTWe6w8pC/7d7rMiAk=";
  };
in
stdenvNoCC.mkDerivation {
  pname = "codegraph";
  inherit version;

  src = fetchurl {
    url = "https://github.com/colbymchenry/codegraph/releases/download/v${version}/codegraph-${platform.name}.tar.gz";
    inherit (platform) sha256;
  };

  nativeBuildInputs = [ makeWrapper ] ++ lib.optionals stdenvNoCC.hostPlatform.isLinux [ autoPatchelfHook ];
  buildInputs = lib.optionals stdenvNoCC.hostPlatform.isLinux [ stdenv.cc.cc.lib ];
  dontBuild = true;
  dontStrip = true;

  installPhase = ''
    runHook preInstall
    mkdir -p "$out"
    cp -R bin lib "$out/"

    # Keep upstream's launcher and its runtime flags, but use Nix's Node.
    ln -s ${nodejs}/bin/node "$out/node"
    install -Dm644 ${licenseFile} "$out/share/licenses/codegraph/LICENSE"
    wrapProgram "$out/bin/codegraph" --set DO_NOT_TRACK 1
    runHook postInstall
  '';

  meta = {
    license = lib.licenses.mit;
    mainProgram = "codegraph";
    platforms = builtins.attrNames platforms;
  };
}
