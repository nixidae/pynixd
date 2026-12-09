#!/usr/bin/env bash
# Build the package that goes in the `NIX_DAEMON_PACKAGE` place, so that
# pynixd answers the functional tests of Nix.
#
# `run.sh` puts `$NIX_DAEMON_PACKAGE/bin` first on the PATH that `startDaemon`
# uses, and `startDaemon` then runs `nix daemon`. So `bin/nix` of this package
# sends `daemon` to pynixd. It sends every other command to the real Nix,
# because `db-migration.sh` and `user-envs-migration.sh` call
# `$NIX_DAEMON_PACKAGE/bin/nix` for ordinary commands, and `isDaemonNewer`
# calls it for `daemon --version`.
#
# Inputs:
#   WORK         the working directory of setup.py. Default /scratch/nixft.
#   PYNIXD_BIN   the pynixd program. Default: pynixd on PATH.
#   REAL_NIX     the nix program. Default: nix on PATH.
#
# It prints the path of the package, for `NIX_DAEMON_PACKAGE`.
set -euo pipefail

WORK=${WORK:-/scratch/nixft}
SHIM=$WORK/shim
PYNIXD_BIN=${PYNIXD_BIN:-$(command -v pynixd || true)}
REAL_NIX=${REAL_NIX:-$(command -v nix || true)}

if [[ -z "$PYNIXD_BIN" || ! -x "$PYNIXD_BIN" ]]; then
    echo "make-shim.sh: set PYNIXD_BIN to the pynixd program" >&2
    exit 2
fi
if [[ -z "$REAL_NIX" || ! -x "$REAL_NIX" ]]; then
    echo "make-shim.sh: set REAL_NIX to the nix program" >&2
    exit 2
fi

rm -rf "${SHIM:?}"
mkdir -p "$SHIM/bin"

# The two paths come from this shell. Everything after them belongs to the
# shim, and this shell must not read any of it.
cat > "$SHIM/bin/nix" <<EOF
#!/usr/bin/env bash
REAL_NIX=$REAL_NIX
PYNIXD_BIN=$PYNIXD_BIN
EOF

cat >> "$SHIM/bin/nix" <<'EOF'
set -euo pipefail

# Find the subcommand. `startDaemon` runs
#   nix --extra-experimental-features 'nix-command' daemon
# so `daemon` is the last word and not the first. A test of `$1` alone sends
# every daemon to the real Nix, and the suite then measures nothing.
#
# The word after a flag is not the subcommand either:
# `--extra-experimental-features` takes a value, so "the first word that is not
# a flag" finds `nix-command`. This looks for the word `daemon` in any place.
# The suite runs no other command that holds that word.
is_daemon=false
wants_version=false
chroot_root=
previous=
for arg in "$@"; do
    case "$arg" in
        daemon) is_daemon=true ;;
        --version) wants_version=true ;;
        *) ;;
    esac
    # `build-remote.sh` starts a daemon over a chroot store with `--store <root>`.
    [[ "$previous" == --store ]] && chroot_root=$arg
    previous=$arg
done

# Only `nix daemon` belongs to pynixd. `nix daemon --version` does not: the
# suite asks it for a version number, and pynixd states the version of the
# protocol and not of Nix.
if [[ "$is_daemon" != true ]] || [[ "$wants_version" == true ]]; then
    exec "$REAL_NIX" "$@"
fi

if [[ -n "$chroot_root" ]]; then
    root=$(readlink -f "$chroot_root")
    work=${TEST_ROOT:-$(dirname "$root")}
    config=$work/pynixd-chroot-config.json
    cat > "$config" <<JSON
{
  "stores": {
    "local": {
      "type": "local-socket",
      "store_path": "$root",
      "nix_bin": "$REAL_NIX",
      "monitor": false,
      "probe": false,
      "daemon": false
    }
  },
  "unix_path": "${NIX_DAEMON_SOCKET_PATH:?}",
  "ssh_port": null,
  "http_port": null
}
JSON
    export PYNIXD_CONFIG=$config PYNIXD_LOG_LEVEL=${NIXFT_PYNIXD_LOG_LEVEL:-INFO}
    exec "$PYNIXD_BIN" daemon 2> >(tee -a "$work/pynixd.log" | grep --line-buffered -v '"level": "\(info\|debug\)"' >&2)
fi

if [[ -z "${NIX_STORE_DIR:-}" || -z "${NIX_STATE_DIR:-}" || -z "${NIX_LOG_DIR:-}" || -z "${NIX_DAEMON_SOCKET_PATH:-}" ]]; then
    echo "shim: NIX_STORE_DIR, NIX_STATE_DIR, NIX_LOG_DIR and NIX_DAEMON_SOCKET_PATH must be set" >&2
    exit 2
fi

# **The suite uses a relocated store, and pynixd serves one since #176.**
# `common/vars.sh` exports `NIX_STORE_DIR=$TEST_ROOT/store` and
# `NIX_STATE_DIR=$TEST_ROOT/var/nix`, so the two directories come straight
# from the environment of the test.
#
# `readlink -f` is necessary. Nix refuses a store when a parent directory of it
# is a symbolic link, and it says so: "the path ... is a symlink; this is not
# allowed for the Nix store and its parent directories". `vars.sh` resolves
# NIX_STORE_DIR for the same reason.
store_dir=$(readlink -f "$NIX_STORE_DIR")
state_dir=$(readlink -f "$NIX_STATE_DIR")

# `NIX_LOG_DIR` is independent of the state in Nix, so pynixd must hear it to
# write a build trace where the suite reads it. `vars.sh` sets it to
# `$TEST_ROOT/var/log/nix` and `init.sh` makes `$NIX_LOG_DIR/drvs`.
log_dir=$(readlink -f "$NIX_LOG_DIR")

# The work of pynixd goes beside the test, and not in the store of the test.
# `TEST_ROOT` is what `vars.sh` builds both directories from.
work=${TEST_ROOT:-$(dirname "$(dirname "$state_dir")")}

# pynixd manages each test store: it runs no Nix daemon and answers every
# operation itself. Issue #1155.
config=$work/pynixd-test-config.json
cat > "$config" <<JSON
{
  "stores": {
    "local": {
      "type": "local-socket",
      "store_dir": "$store_dir",
      "state_dir": "$state_dir",
      "log_dir": "$log_dir",
      "nix_bin": "$REAL_NIX",
      "monitor": false,
      "probe": false,
      "daemon": false
    }
  },
  "unix_path": "$NIX_DAEMON_SOCKET_PATH",
  "ssh_port": null,
  "http_port": null
}
JSON

export PYNIXD_CONFIG=$config
# `reach.py` counts the operations of each test from `client_op_timing`, an
# info line, so the whole log goes beside the test. The test's stderr keeps
# what the default level gives it: an info line there reaches the output that
# a script greps. `NIXFT_PYNIXD_LOG_LEVEL=DEBUG` adds the scheduler's lines to the log.
export PYNIXD_LOG_LEVEL=${NIXFT_PYNIXD_LOG_LEVEL:-INFO}
# The suite starts this in the background and waits for the socket to appear.
exec "$PYNIXD_BIN" daemon 2> >(tee -a "$work/pynixd.log" | grep --line-buffered -v '"level": "\(info\|debug\)"' >&2)
EOF

chmod +x "$SHIM/bin/nix"
echo "$SHIM"
