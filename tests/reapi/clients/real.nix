# Real projects, with their own build systems, in the form `default.nix` has.
# `ran` comes from the compiler's own dependency files, of a build with no
# server: an object is to run when no earlier arm had the same edits of what
# it reads.
{
  lib,
  pkgs,
  toolchain,
  siso,
}:
let
  cc = toolchain pkgs.hello;
  order = [
    "first"
    "again"
    "moved"
    "unread"
    "source"
    "header"
    "both"
  ];

  project =
    name:
    {
      src,
      unread,
      source,
      header,
      tools,
      attrs ? { },
      configure,
      build,
      local,
      collect,
      # Where the build with no server has its dependency files.
      depfiles ? ".",
      # What an arm runs besides the compiles.
      more ? { },
    }:
    let
      change = {
        ${unread} = "more";
        ${source} = "int reapi_edit = 1;";
        ${header} = "extern int reapi_edit;";
      };
      edits = {
        first = null;
        again = null;
        moved = [ ];
        unread = [ unread ];
        source = [ source ];
        header = [ header ];
        both = [
          source
          header
        ];
      };
      arm =
        edit: files:
        let
          common = remote: {
            pname = "reapi-${name}-${edit}";
            version = "0";
            src =
              if files == null then
                src
              else
                pkgs.applyPatches {
                  name = "${name}-${edit}";
                  inherit src;
                  postPatch = lib.concatMapStrings (file: "echo '${change.${file}}' >> ${file}\n") files;
                };
            strictDeps = true;
            nativeBuildInputs = tools ++ [ (pkgs.writeShellScriptBin "unrelated" edit) ];
            # Not `CC`: the setup hook of the stdenv sets that to `gcc`.
            compiler = "${cc}/bin/gcc";
            preConfigure = ''
              export CC=$compiler
              ${configure}
            '';
            # The stdenv's hooks put `$out/lib` in it.
            buildPhase = ''
              runHook preBuild
              unset NIX_LDFLAGS
              # recc sends it, and the stdenv takes it from the newest file of the source.
              export SOURCE_DATE_EPOCH=315532800
              ${if remote then build else local}
              runHook postBuild
            '';
            installPhase = ''
              runHook preInstall
              mkdir -p $out
              ${collect}
              ${lib.optionalString (!remote) ''
                mkdir -p $deps
                cd ${depfiles}; find . \( -name '*.d' -o -name '*.Po' -o -name '*.Plo' \) -exec cp --parents -t $deps {} +
              ''}
              runHook postInstall
            '';
            dontFixup = true;
          };
          drv = pkgs.stdenv.mkDerivation (attrs // common true // { requiredSystemFeatures = [ "reapi" ]; });
        in
        {
          drv = pkgs.writeText "${name}-${edit}.json" (builtins.toJSON drv.drvAttrs);
          local = pkgs.stdenv.mkDerivation (
            attrs
            // common false
            // {
              outputs = [
                "out"
                "deps"
              ];
            }
          );
          ran = "${ran}/${edit}";
        };
      arms = lib.mapAttrs arm edits;
      ran = pkgs.runCommand "${name}-ran" {
        nativeBuildInputs = [ pkgs.python3 ];
        ARMS = builtins.toJSON (
          map (edit: {
            name = edit;
            edits = if edits.${edit} == null then [ ] else edits.${edit};
            deps = "${arms.${edit}.local.deps}";
            more = more.${edit} or [ ];
          }) order
        );
      } "RAN=$out python3 ${./ran.py}";
    in
    {
      inherit order arms;
      outputs = { };
    };
  bazel = import ./bazel.nix { inherit lib pkgs; };
  buck2 = remote: ''
    export HOME=$NIX_BUILD_TOP/home SSL_CERT_FILE=${pkgs.cacert}/etc/ssl/certs/ca-bundle.crt; mkdir $HOME
    substitute buckconfig.in .buckconfig --subst-var-by cc "$compiler" \
      --subst-var-by ar ${pkgs.binutils-unwrapped}/bin/ar --subst-var-by python ${pkgs.python3}/bin/python3 \
      --subst-var-by remote ${lib.boolToString remote} --subst-var-by address "''${REAPI_ADDRESS:-127.0.0.1:1}"
    buck2 build //:zstd --out zstd || { cat buck-out/v2/log/*/*.log 2>/dev/null | tail -50; false; }
    buck2 kill
  '';
  # Buck2's prelude and Bazel give each compile every header of its target and of what that depends on.
  declared = name: ''
    for source in lib/{common,compress,decompress,dictBuilder}/*.c lib/decompress/*.S programs/*.c; do
      mkdir -p declared/$(dirname $source)
      case $source in programs/*) own=programs/*.h ;; *) own= ;; esac
      echo object: $source lib/*.h lib/*/*.h $own > declared/$(dirname $source)/$(basename ${name}).d
    done
  '';
in
lib.mapAttrs project {
  # Buck2 with the prelude it bundles: its own tools in Python, argument files, trees of symbolic links to headers.
  buckzstd = {
    inherit (pkgs.zstd) src;
    unread = "README.md";
    source = "lib/compress/zstd_lazy.c";
    header = "lib/common/bitstream.h";
    tools = [ pkgs.buck2 ];
    configure = ''
      find . -name BUCK -delete
      cp -r --no-preserve=mode ${./real/buck2}/. .
      mkdir none prelude; touch .buckroot
    '';
    build = buck2 true;
    local = buck2 false + declared "$source | sed 's/S$/S.o/'";
    depfiles = "declared";
    collect = ''
      find buck-out/v2/art/root -name '*.o' -exec cp --parents -t $out {} +
      cp zstd $out/
    '';
  };
  bazelzstd = {
    inherit (pkgs.zstd) src;
    unread = "README.md";
    source = "lib/compress/zstd_lazy.c";
    header = "lib/common/bitstream.h";
    tools = [ pkgs.bazel_8 ];
    configure = ''
      cp -r --no-preserve=mode ${./real/bazel}/. .
    '';
    build = ''${bazel} --remote_executor="unix:$REAPI_SOCKET" --spawn_strategy=remote //:zstd'';
    local = ''
      ${bazel} --spawn_strategy=local //:zstd
      ${declared "$source | sed 's/\\.[cS]$/.d/'"}
    '';
    depfiles = "declared";
    # The header's edit changes no object.
    more = {
      first = [ "zstd" ];
      source = [ "zstd" ];
    };
    collect = ''
      find bazel-bin/_objs/ -name '*.o' -exec cp --parents -t $out {} +
      cp bazel-bin/zstd $out/
    '';
  };
  # meson and Siso, which takes the place of ninja.
  zstd = {
    inherit (pkgs.zstd) src;
    unread = "README.md";
    source = "lib/compress/zstd_lazy.c";
    header = "lib/common/bitstream.h";
    tools = [
      siso
      pkgs.meson
      pkgs.ninja
      pkgs.pkg-config
    ];
    attrs = {
      dontUseMesonConfigure = true;
      dontUseNinjaBuild = true;
      dontUseNinjaInstall = true;
    };
    configure = ''
      install -D ${./real/main.star} build/config/siso/main.star
      meson setup out build/meson --buildtype=plain --prefix=/usr/local -Dbin_tests=false
      cd out
    '';
    build = ''
      SISO_REAPI_ADDRESS="unix://$REAPI_SOCKET" RBE_service_no_security=true \
        siso ninja -strict_remote -reapi_insecure -reapi_instance "" -C . ||
        { cat siso_output siso_failed_commands.sh; false; }
    '';
    # ninja names the files by shorter paths than Siso, so `__FILE__` is another.
    local = ''
      cp -a . ../ninja; ninja -d keepdepfile -C ../ninja
      siso ninja -offline -C .
    '';
    depfiles = "../ninja";
    collect = ''
      find . -name '*.o' -exec cp --parents -t $out {} +
      cp lib/libzstd.so programs/zstd $out/
    '';
  };
  # autotools, libtool and recc: a configured header, and headers of a package.
  curl = {
    inherit (pkgs.curl) src;
    unread = "README";
    source = "lib/altsvc.c";
    header = "lib/multihandle.h";
    tools = [
      pkgs.buildbox
      pkgs.pkg-config
      pkgs.perl
    ];
    attrs = {
      buildInputs = [ pkgs.zlib ];
      dontAddPrefix = true;
      # The local build has two outputs.
      setOutputFlags = false;
      dontAddDisableDepTrack = true;
      configureFlags = [
        "--prefix=/usr/local"
        "--disable-static"
        "--without-ssl"
        "--without-libpsl"
        "--disable-docs"
        "--disable-manual"
        "--with-zlib=${pkgs.zlib.dev}"
        "LDFLAGS=-L${pkgs.zlib}/lib"
      ];
    };
    configure = "patchShebangs .";
    build = ''
      # recc sends the `PATH`, and the compiler needs none.
      export RECC_REMOTE_ENV_PATH=/no-such-path
      export RECC_SERVER="unix:$REAPI_SOCKET" RECC_PROJECT_ROOT=$PWD
      make -j$NIX_BUILD_CORES V=1 CC="recc $compiler"
    '';
    local = ''make -j$NIX_BUILD_CORES CC="$compiler"'';
    collect = ''
      find lib src -name '*.o' -exec cp --parents -t $out {} +
      cp lib/.libs/libcurl.so src/.libs/curl $out/
    '';
  };
}
