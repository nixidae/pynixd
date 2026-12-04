/**
  The Remote Execution API as a Python package, `reapi_proto`.

  The files move out of `build/bazel/...` and `google/bytestream`: the Python
  package `build` is PyPA's. The protobuf packages inside keep their names, so
  the gRPC method names and the type URLs are the protocol's own.
*/
{
  lib,
  runCommand,
  fetchurl,
  fetchFromGitHub,
  protobuf,
  python3Packages,
}:
let
  remoteApis = fetchFromGitHub {
    owner = "bazelbuild";
    repo = "remote-apis";
    rev = "9e084d0e43e717128ee72b5be584a7ba33e8006b"; # v2.12.0
    hash = "sha256-BkCOegFvMEoz8iqLAtFvkxGk6nkgQkDLcV5yoLGdPLI=";
  };
  byteStream = fetchurl {
    url = "https://raw.githubusercontent.com/googleapis/googleapis/9415ba048aa587b1b2df2b96fc00aa009c831597/google/bytestream/bytestream.proto";
    hash = "sha256-lhuDPzX0vcUd9LygF8/9uimYk+iXYr+AQUZVYBBt09Y=";
  };
  # protoc's plugins are processes of their own, and each imports its closure.
  generators = python3Packages.python.withPackages (ps: [
    ps.grpclib
    ps.mypy-protobuf
  ]);
  commonProtos = "${python3Packages.googleapis-common-protos}/${python3Packages.python.sitePackages}";
in
python3Packages.toPythonModule (
  runCommand "reapi-proto"
    {
      # nixkube lifts pynixd's propagated inputs into its Python set, and
      # pyproject.nix's `nixpkgsPrebuilt` reads both: without them sg1's
      # render failed with "attribute 'version' missing". Its pyproject's.
      pname = "reapi-proto";
      version = "2.12.0";
      nativeBuildInputs = [
        protobuf
        generators
      ];
      propagatedBuildInputs = [
        python3Packages.grpclib
        python3Packages.protobuf
        python3Packages.googleapis-common-protos
      ];
      passthru.source = remoteApis;
      # bazelbuild/remote-apis and googleapis' bytestream.proto are Apache-2.0.
      meta.license = lib.licenses.asl20;
    }
    ''
      mkdir -p proto/reapi_proto "$out/${python3Packages.python.sitePackages}/reapi_proto"
      cp --no-preserve=mode ${remoteApis}/build/bazel/remote/execution/v2/remote_execution.proto proto/reapi_proto/
      cp --no-preserve=mode ${remoteApis}/build/bazel/semver/semver.proto proto/reapi_proto/
      cp --no-preserve=mode ${byteStream} proto/reapi_proto/bytestream.proto
      substituteInPlace proto/reapi_proto/remote_execution.proto \
        --replace-fail 'build/bazel/semver/semver.proto' 'reapi_proto/semver.proto'
      # googleapis-common-protos ships the module under this name, and the file under another.
      install -D -m 0644 ${commonProtos}/google/longrunning/operations_proto.proto \
        proto/google/longrunning/operations.proto
      site="$out/${python3Packages.python.sitePackages}"
      protoc --proto_path=proto --proto_path=${commonProtos} \
        --python_out="$site" --grpclib_python_out="$site" --mypy_out="$site" \
        reapi_proto/remote_execution.proto reapi_proto/semver.proto reapi_proto/bytestream.proto
      touch "$site/reapi_proto/__init__.py" "$site/reapi_proto/py.typed"
      python3 -m compileall -q --invalidation-mode unchecked-hash "$site"
    ''
)
