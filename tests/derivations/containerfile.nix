/**
  The Containerfile builds of `tests/root/test_containerfile.py`, one per engine, as a JSON file the guest reads
  through `PYNIXD_CONTAINERFILE_CASES`.

  Each case holds the attributes `lib.containerfile.buildAttrs` gives and the store paths of its inputs: the
  guest has no network and no nixpkgs. The test copies the inputs into the pynixd store it builds in, and
  `tests/root/containerfile.nix` makes the derivation there. The JSON's references put the inputs in the guest.

  The base image carries a setuid file: an engine unpacks it only with Nix's syscall filter off.
*/
{
  lib,
  runCommand,
  writeText,
  dockerTools,
  busybox,
  containerfile,
  pynixd-containerfile,
  cacert,
}:
let
  base = containerfile.ociLayout {
    image = dockerTools.buildLayeredImage {
      name = "containerfile-test-base";
      tag = "1";
      contents = [ busybox ];
      fakeRootCommands = ''
        mkdir -p opt
        cp ${lib.getExe busybox} opt/setuid
        chmod 4755 opt/setuid
      '';
    };
  };
  context = runCommand "containerfile-test-context" { } ''
    mkdir $out
    echo "hi from the context" > $out/hello
    cat > $out/Containerfile <<'EOF'
    FROM base
    ARG GREETING=unset
    COPY hello /hello
    RUN cat /hello > /ran && echo "$GREETING" >> /ran && test -u /opt/setuid
    EOF
  '';
  # What users bring: a Docker Hub tag and a package manager. Only `test_an_engine_pulls_from_a_registry_*` builds it.
  networkContext = runCommand "containerfile-test-network-context" { } ''
    mkdir $out
    echo "hi from the context" > $out/hello
    cat > $out/Containerfile <<'EOF'
    FROM docker.io/library/alpine:3.21
    RUN apk add --no-cache jq
    COPY hello /hello
    EOF
  '';
  attrs = engine: {
    ${engine} = {
      inherit context;
      args = {
        bases.base = base;
        buildArgs.GREETING = "hello from ${engine}";
      };
    };
    "${engine}-network" = {
      context = networkContext;
      args = { };
    };
  };
  caseAttrs =
    name: engine: case:
    containerfile.buildAttrs (
      {
        name = "containerfile-test-${name}";
        inherit engine;
        inherit (case) context;
        tag = "test";
      }
      // case.args
    );
  # Strings only: the guest gives them to `derivation` and adds `inputs` as their context.
  plain = lib.mapAttrsRecursive (
    _: v: if builtins.isString v then builtins.unsafeDiscardStringContext v else v
  );
  # Attributes and built inputs, never the image's `.drv`: the guest's closure-info runs
  # `exportReferencesGraph`, which adds the outputs of every `.drv` in the closure, so the host would have to
  # build the image the guest is to build.
  cases = lib.concatMapAttrs (
    engine: spec:
    lib.mapAttrs (name: case: {
      attrs = plain (caseAttrs name engine case);
      inputs = map toString (
        [
          pynixd-containerfile
          cacert
          base
          case.context
        ]
        ++ spec.packages
      );
    }) (attrs engine)
  ) containerfile.engines;
in
writeText "containerfile-cases.json" (builtins.toJSON cases)
