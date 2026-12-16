/**
  Containerfile builds: a container engine in the build sandbox writes the image to the store as an OCI image
  layout (nixidae/nixidae#1944).

  Each build requires the features `containerfile` and `uid-range`. pynixd's `containerfile` plugin gives such
  a build the network, no syscall filter and a layer cache. A store without the plugin refuses the build as a
  missing feature. Only pynixd with the plugin builds it: tested in `pynixd/tests/root/test_containerfile.py`.

  The output's path names the inputs, not the image: a second build of the same derivation can give other
  bytes. `pynixd/docs/design/containerfile.md` holds what that costs.
*/
{
  lib,
  stdenv,
  runCommand,
  buildah,
  buildkit,
  runc,
  skopeo,
  cacert,
  pynixd-containerfile,
}:
let
  /**
    The engines, by the name `build` takes: the programs each one runs, and the packages that hold them.
  */
  engines = {
    buildah = {
      packages = [ buildah ];
      executables.buildah = lib.getExe buildah;
    };
    buildkit = {
      packages = [
        buildkit
        runc
      ];
      executables = {
        buildkitd = lib.getExe' buildkit "buildkitd";
        buildctl = lib.getExe' buildkit "buildctl";
        runc = lib.getExe runc;
      };
    };
  };

  /**
    The attributes of the derivation `build` makes from the same arguments. A test gives them to `derivation`
    where the image's `.drv` cannot travel.
  */
  buildAttrs =
    {
      name,
      context,
      containerfile ? context + "/Containerfile",
      engine ? "buildah",
      tag ? "latest",
      target ? null,
      buildArgs ? { },
      bases ? { },
      noCache ? false,
      system ? stdenv.hostPlatform.system,
    }:
    assert lib.assertMsg (engines ? ${engine})
      "containerfile.build: no engine is called '${engine}'; these are: ${lib.concatStringsSep ", " (lib.attrNames engines)}";
    {
      inherit
        name
        system
        context
        containerfile
        engine
        tag
        target
        buildArgs
        bases
        noCache
        ;
      inherit (engines.${engine}) executables;
      builder = lib.getExe pynixd-containerfile;
      __structuredAttrs = true;
      outputs = [ "out" ];
      requiredSystemFeatures = [
        "containerfile"
        "uid-range"
      ];
      caFile = "${cacert}/etc/ssl/certs/ca-bundle.crt";
    };

  /**
    An image built from a Containerfile, as an OCI image layout: `oci-layout`, `index.json` with one manifest
    named `tag`, and `blobs/`.

    # Inputs

    `name`
    : The derivation's name.

    `context`
    : The build context, a directory: a path or a derivation. Its `.dockerignore` applies.

    `containerfile`
    : The Containerfile. Default: `Containerfile` in `context`.

    `engine`
    : `"buildah"` or `"buildkit"`. Default: `"buildah"`.

    `tag`
    : The name of the image in the layout. Default: `"latest"`.

    `target`
    : The stage to build, or `null` for the last one.

    `buildArgs`
    : `ARG` values, by name.

    `bases`
    : Images from the store, by the name a `FROM` line gives them: OCI layouts (`ociLayout` makes one). A name
      here reaches no registry.

    `noCache`
    : Build every step again, past the engine's cache.

    `system`
    : The image's platform, as a Nix system. Default: the host's.

    # Examples
    :::{.example}
    ## `containerfile.build` usage example

    ```nix
    containerfile.build {
      name = "app";
      context = ./.;
      engine = "buildkit";
      buildArgs.VERSION = "1.2";
    }
    ```

    :::
  */
  build = args: derivation (buildAttrs args);

  /**
    A Docker archive from the store (`dockerTools.buildImage`, `buildLayeredImage`) as an OCI image layout,
    for `bases`.

    # Inputs

    `image`
    : The archive.

    `tag`
    : The name of the image in the layout. Default: `"latest"`.
  */
  ociLayout =
    {
      image,
      tag ? "latest",
    }:
    runCommand "${lib.removeSuffix ".tar.gz" image.name}-oci" { nativeBuildInputs = [ skopeo ]; } ''
      skopeo --insecure-policy --tmpdir "$TMPDIR" copy docker-archive:${image} oci:$out:${tag}
    '';
in
{
  inherit
    build
    buildAttrs
    engines
    ociLayout
    ;
}
