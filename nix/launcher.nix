/**
  `pynixd-launcher`, a build pod's first process in its build container
  (`docs/design/build-pod-isolation.md`). nixkube binds it at `/bin/launcher`,
  outside the container's `/nix`, which holds the build's inputs alone.

  Static musl from `pkgsStatic`, as `agent.nix` is: no store references, so
  the binary adds nothing to the build's store.
*/
{
  lib,
  rustPlatform,
  runCommand,
}:
rustPlatform.buildRustPackage (finalAttrs: {
  pname = "pynixd-launcher";
  version = "1.0.0";
  src = lib.fileset.toSource {
    root = ../launcher;
    fileset = lib.fileset.unions [
      ../launcher/Cargo.toml
      ../launcher/Cargo.lock
      ../launcher/src
    ];
  };
  cargoLock.lockFile = ../launcher/Cargo.lock;
  env.RUSTFLAGS = "-C target-feature=+crt-static -C relocation-model=static";
  doCheck = false;
  stripAllList = [ "bin" ];
  allowedReferences = [ ];
  meta.mainProgram = "pynixd-launcher";

  # The contract the controller relies on: nothing runs before `ready`, the builder's output reaches the FIFO,
  # and every end writes `exit`, a builder that never started included.
  passthru.tests.contract = runCommand "pynixd-launcher-contract" { } ''
    L=${lib.getExe finalAttrs.finalPackage}
    D=$PWD/d
    mkdir $D && mkfifo $D/log
    expect() { [ "$1" = "$2" ] || { echo "expected '$2', got '$1': $3" >&2; exit 1; }; }

    cat $D/log > got &
    $L $D -- /bin/sh -c 'echo out; echo err >&2; exit 7' & launched=$!
    sleep 0.5
    [ ! -e $D/exit ] || { echo "the builder ran before ready" >&2; exit 1; }
    touch $D/ready
    wait $launched && status=0 || status=$?
    wait
    expect "$status" 7 "launcher's exit"
    expect "$(cat $D/exit)" 7 "exit file"
    expect "$(sort got | tr '\n' ' ')" "err out " "log"

    rm $D/exit; cat $D/log > /dev/null &
    $L $D -- /bin/sh -c 'kill -TERM $$' && status=0 || status=$?
    wait
    expect "$(cat $D/exit)" 143 "a signalled builder"

    rm $D/exit; cat $D/log > got &
    $L $D -- /nonexistent && status=0 || status=$?
    wait
    expect "$(cat $D/exit)" 127 "a builder that never started"
    grep -q "launcher: starting /nonexistent" got || { echo "no reason in the log" >&2; exit 1; }
    touch $out
  '';
})
