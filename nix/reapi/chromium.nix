/**
  Targets of a nixpkgs Chromium, with every C, C++ and assembler compile a REAPI
  action. Siso runs in the derivation and asks the server that pynixd serves to
  that build (`$REAPI_SOCKET`), so a builder needs the `reapi` system feature.

  # Inputs

  `chromium`
  : a Chromium from nixpkgs' recipe (`chromium.browser`)

  `targets`
  : what to build

  `keepGoing`
  : Siso goes on past a failed step (`-k 0`), so one run lists every failure

  # Output

  Siso's metrics and output, its dependency log as text (`deps`), and
  `objects`: the SHA-256 of every object file.
*/
{
  lib,
  siso,
}:
{
  chromium,
  targets,
  keepGoing ? false,
}:
let
  toolchain = import ./toolchain.nix { inherit lib; } chromium;
in
chromium.overrideAttrs (old: {
  pname = "${old.pname}-reapi";
  outputs = [ "out" ];
  requiredSystemFeatures = (old.requiredSystemFeatures or [ ]) ++ [ "reapi" ];

  # `gn gen` writes the compiler's path and `CPPFLAGS` into every command.
  # The inputs' headers are copies under the source tree, merged in the
  # wrapper's search order: siso hashes each by content, and no store path
  # reaches a command, so an input that moves changes only what reads it.
  preConfigure = (old.preConfigure or "") + ''
    export CC=${toolchain}/bin/clang CXX=${toolchain}/bin/clang++
    export CC_FOR_BUILD=$CC CXX_FOR_BUILD=$CXX BUILD_CC=$CC BUILD_CXX=$CXX
    nixSysroot() {
      local into=$1 previous= word
      mkdir -p "$into"
      set -f
      for word in $2; do
        if [[ $previous == -isystem && -d $word ]]; then
          cp -rL --update=none --no-preserve=mode "$word/." "$into/"
        fi
        previous=$word
      done
      set +f
    }
    nixSysroot nix-sysroot/target "$NIX_CFLAGS_COMPILE"
    nixSysroot nix-sysroot/build "''${NIX_CFLAGS_COMPILE_FOR_BUILD-}"
    export CPPFLAGS="-isystem ../../nix-sysroot/target" BUILD_CPPFLAGS="-isystem ../../nix-sysroot/build"
    du -sh nix-sysroot/*
  '';
  postConfigure = (old.postConfigure or "") + ''
    install -m 0644 ${./main.star} build/config/siso/main.star
  '';

  buildPhase = ''
    runHook preBuild
    SISO_REAPI_ADDRESS="unix://$REAPI_SOCKET" RBE_service_no_security=true \
      ${lib.getExe' siso "siso"} ninja -reapi_insecure -strict_remote -reapi_instance "" \
        -local_jobs "$NIX_BUILD_CORES" ${lib.optionalString keepGoing "-k 0"} -metrics_json siso_metrics.json -C out/Release ${lib.escapeShellArgs targets} ||
      { tail -n 200 out/Release/siso_output; false; }
    runHook postBuild
  '';
  installPhase = ''
    runHook preInstall
    mkdir -p $out
    cp out/Release/siso_metrics.json out/Release/siso_output $out/
    ${lib.getExe' siso "siso"} query deps -C out/Release > $out/deps
    (cd out/Release && find obj -name '*.o' -print0 | sort -z | xargs -0 sha256sum) > $out/objects
    runHook postInstall
  '';
  dontFixup = true;
  postFixup = "";
  doCheck = false;
  doInstallCheck = false;
})
