{ buildNpmPackage, importNpmLock, nodejs, makeWrapper }:

buildNpmPackage {
  pname = "ledger-gitnexus";
  version = (builtins.fromJSON (builtins.readFile ./package.json)).dependencies.gitnexus;
  src = ./.;
  inherit nodejs;
  npmDeps = importNpmLock { npmRoot = ./.; };
  inherit (importNpmLock) npmConfigHook;
  # The published dependencies carry native prebuilds. Do not fetch or build
  # extra grammars through npm lifecycle scripts in the Nix sandbox.
  npmRebuildFlags = [ "--ignore-scripts" ];
  dontNpmBuild = true;
  nativeBuildInputs = [ makeWrapper ];

  installPhase = ''
    runHook preInstall
    mkdir -p "$out/lib/gitnexus" "$out/bin"

    # LadybugDB otherwise copies this addon at startup, after the store
    # output has become read-only.
    platform=$(node -p 'process.platform + "-" + process.arch')
    install -m644 "node_modules/@ladybugdb/core-$platform/lbugjs.node" \
      node_modules/@ladybugdb/core/lbugjs.node

    cp -R node_modules "$out/lib/gitnexus/"
    makeWrapper ${nodejs}/bin/node "$out/bin/gitnexus" \
      --add-flags "$out/lib/gitnexus/node_modules/gitnexus/dist/cli/index.js"
    runHook postInstall
  '';
}
