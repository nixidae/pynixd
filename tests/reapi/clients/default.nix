# One C project, built by each REAPI client: which actions a change of the
# source runs again (nixidae/nixidae#1599). Each client reads the same files,
# as a source that only a fileset chose, and as that source with a patch.
#
# `<client>.arms.<arm>`: `drv`, the build with REAPI; `local`, the same without
# a server; `ran`, the first output of each action that is to run, when the
# arms are built in the order of `order` in one store.
{
  lib,
  pkgs,
  toolchain,
  siso,
}:
let
  inherit (lib) fileset;
  root = ./project;
  shared = fileset.unions [
    ./project/src
    ./project/include
    ./project/README
  ];

  cc = toolchain pkgs.hello;
  objects = [
    "a.o"
    "b.o"
    "c.o"
    "d.o"
    "main.o"
  ];

  edit = name: ./edits + "/${name}.patch";
  edits = {
    first = null;
    again = null;
    moved = [ ];
    unread = [ (edit "unread") ];
    comment = [ (edit "comment") ];
    source = [ (edit "source") ];
    leaf = [ (edit "leaf") ];
    header = [ (edit "header") ];
    both = [
      (edit "source")
      (edit "header")
    ];
  };
  order = [
    "first"
    "again"
    "moved"
    "unread"
    "comment"
    "source"
    "leaf"
    "header"
    "both"
  ];
  # Every one of these is an action of the arm that no arm before it had.
  ran = {
    first = objects ++ [ "program" ];
    again = [ ];
    moved = [ ];
    unread = [ ];
    # The same object, so the same link.
    comment = [ "d.o" ];
    source = [
      "d.o"
      "program"
    ];
    leaf = [
      "d.o"
      "program"
    ];
    header = [
      "a.o"
      "b.o"
      "program"
    ];
    # Each object is an earlier arm's.
    both = [ "program" ];
  };

  client =
    name:
    {
      files,
      tools,
      build,
      local,
      outputs ? { },
      # An arm's actions besides the compiles and the link.
      more ? { },
      collect ? ''
        cp *.o program $out/
      '',
    }:
    let
      src = fileset.toSource {
        inherit root;
        fileset = fileset.unions ([ shared ] ++ files);
      };
      arm =
        edit: patches:
        let
          attrs = remote: {
            pname = "reapi-${name}-${edit}";
            version = "0";
            src =
              if patches == null then
                src
              else
                pkgs.applyPatches {
                  name = "${name}-${edit}";
                  inherit src patches;
                };
            # One of the inputs is in the `PATH` and no action names it.
            nativeBuildInputs = tools ++ [ (pkgs.writeShellScriptBin "unrelated" edit) ];
            # Not `CC`: the setup hook of the stdenv sets that to `gcc`.
            compiler = "${cc}/bin/gcc";
            dontConfigure = true;
            # The stdenv's hooks put `$out/lib` in it, and an action has no environment.
            preBuild = "unset NIX_LDFLAGS";
            buildPhase = ''
              runHook preBuild
              ${if remote then build else local}
              runHook postBuild
            '';
            installPhase = ''
              runHook preInstall
              mkdir -p $out
              ${collect}
              runHook postInstall
            '';
            dontFixup = true;
          };
          drv = pkgs.stdenv.mkDerivation (attrs true // { requiredSystemFeatures = [ "reapi" ]; });
        in
        {
          # A store with no `.drv` builds it from this, and the closure of this is what it reads.
          drv = pkgs.writeText "${name}-${edit}.json" (builtins.toJSON drv.drvAttrs);
          local = pkgs.stdenv.mkDerivation (attrs false);
          ran = pkgs.writeText "ran" (lib.concatLines (ran.${edit} ++ more.${edit} or [ ]));
        };
    in
    {
      inherit order outputs;
      arms = lib.mapAttrs arm edits;
    };
  bazel = import ./bazel.nix { inherit lib pkgs; };
  just = remote: ''
    export HOME=$NIX_BUILD_TOP/home; mkdir $HOME; touch ROOT
    substitute just/TARGETS.in TARGETS --subst-var-by cc "$compiler"
    just install --compatible -L '["env","--"]' -o staged ${remote}
  '';
  buck2 = remote: ''
    export HOME=$NIX_BUILD_TOP/home; mkdir $HOME
    # It reads the certificates whether it needs them or not.
    export SSL_CERT_FILE=${pkgs.cacert}/etc/ssl/certs/ca-bundle.crt
    substitute buck2/buckconfig.in .buckconfig --subst-var-by cc "$compiler" \
      --subst-var-by remote ${lib.boolToString remote} --subst-var-by address "''${REAPI_ADDRESS:-127.0.0.1:1}"
    cp buck2/BUCK buck2/rules.bzl .
    touch .buckroot; mkdir prelude; touch prelude/prelude.bzl
    buck2 build //:program --out staged || { cat buck-out/v2/log/*/*.log 2>/dev/null | tail -50; false; }
    buck2 kill
  '';
in
lib.mapAttrs client {
  siso = {
    files = [
      ./project/build.ninja.in
      ./project/siso
    ];
    tools = [
      siso
      pkgs.ninja
    ];
    build = ''
      install -D siso/main.star build/config/siso/main.star
      mkdir out
      substitute build.ninja.in out/build.ninja --subst-var-by cc "$compiler"
      SISO_REAPI_ADDRESS="unix://$REAPI_SOCKET" RBE_service_no_security=true \
        siso ninja -strict_remote -reapi_insecure -reapi_instance "" -C out ||
        { cat out/siso_output out/siso_failed_commands.sh; false; }
      cd out
    '';
    local = ''
      mkdir out
      substitute build.ninja.in out/build.ninja --subst-var-by cc "$compiler"
      ninja -C out
      cd out
    '';
  };
  recc = {
    files = [ ./project/Makefile ];
    tools = [ pkgs.buildbox ];
    build = ''
      # recc sends the `PATH`, and the compiler needs none.
      export RECC_REMOTE_ENV_PATH=/no-such-path
      export RECC_SERVER="unix:$REAPI_SOCKET" RECC_PROJECT_ROOT=$PWD RECC_LOG_LEVEL=debug
      make -j$NIX_BUILD_CORES RUN=recc CC="$compiler"
    '';
    local = ''
      make -j$NIX_BUILD_CORES CC="$compiler"
    '';
  };
  bazel = {
    files = [
      ./project/MODULE.bazel
      ./project/BUILD.bazel
      ./project/extra
    ];
    tools = [ pkgs.bazel_8 ];
    build = ''
      ${bazel} --remote_executor="unix:$REAPI_SOCKET" --spawn_strategy=remote //:program //extra
    '';
    local = ''
      ${bazel} --spawn_strategy=local //:program //extra
    '';
    # A compile reads the headers of each library it depends on, the private ones too.
    more = {
      first = [
        "tree"
        "joined"
        "script.out"
      ];
      leaf = [ "main.o" ];
      header = [ "main.o" ];
    };
    # A compile's first output is its dependency file.
    outputs = lib.listToAttrs (
      map (name: lib.nameValuePair "${lib.removeSuffix ".o" name}.d" name) objects
    );
    collect = ''
      cp bazel-bin/_objs/*/*.o bazel-bin/program $out/
      cp -r bazel-bin/extra/tree bazel-bin/extra/joined bazel-bin/extra/script.out $out/
    '';
  };
  # It speaks TCP alone.
  just = {
    files = [ ./project/just ];
    tools = [ pkgs.justbuild ];
    build = just "-r \"$REAPI_ADDRESS\"";
    local = just "";
    collect = ''
      cp -r staged/. $out/
    '';
  };
  # So does this.
  buck2 = {
    files = [ ./project/buck2 ];
    tools = [ pkgs.buck2 ];
    build = buck2 true;
    local = buck2 false;
    collect = ''
      cp staged/* $out/
    '';
  };
}
