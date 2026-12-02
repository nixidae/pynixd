# A command line of Bazel, up to what it builds.
{ lib, pkgs }:
let
  # What rules_cc reads from the network. nixpkgs' own test has the same module.
  inherit (pkgs.bazel_8.passthru.tests) cpp;
in
lib.concatStringsSep " " [
  "mkdir repo_cache;"
  "${lib.getExe pkgs.lndir} -silent ${cpp.bazelRepoCache}/repo_cache repo_cache;"
  "export HOME=$NIX_BUILD_TOP/home CC=$compiler USE_BAZEL_VERSION=${pkgs.bazel_8.version}; mkdir $HOME;"
  "bazel --batch build --registry=file://${cpp.registry} --repository_cache=repo_cache"
  "--verbose_failures --subcommands --force_pic --incompatible_strict_action_env --remote_download_outputs=all"
]
