# The extended set on a schedule (nixidae/nixidae#1247): each suite that
# `tests/suites.toml` flags, with `-m extended`, and the guest tests that take
# too long for the daily `tests.nix`. nixidae renders this to
# `.github/workflows/pynixd-extended.yml`.
#
# One job for one commit: `nix run --file . ci-cli -- run pynixd-extended
# --rev REV --select upgrade`, from the nixidae root.
#
# The extended suites run with pytest on the runner. `root` needs a root user
# and runs in the guest driver only (`internal.tests.guest-extended`). A
# suite's `lanes` run it again in that lane's shell (`internal.laneShells`,
# nixidae/nixidae#1249).
{
  lib,
  ghalib,
}:
let
  pinned = import ./pinned.nix { inherit lib ghalib; };
  guest = import ./guest.nix { inherit lib ghalib; };

  suites = lib.filterAttrs (
    _: suite: (suite.extended or false) && (suite.user or "tester") != "root"
  ) (builtins.fromTOML (builtins.readFile ../../tests/suites.toml));

  # `ciCases` in `default.nix` refuses a name that is no job here.
  selectable =
    id: job:
    let
      wanted =
        "github.event_name != 'workflow_dispatch' || inputs.select == ''"
        + " || contains(format(',{0},', inputs.select), ',${id},')";
    in
    job // { "if" = if job ? "if" then "(${job."if"}) && (${wanted})" else wanted; };

  # A job for each Kubernetes test: the first one alone ran for 52 minutes and had not ended
  # (nixidae/nixidae#1860), and a red one does not hide the others.
  kubernetes =
    attr: name:
    guest.sandboxed {
      artifact = "pynixd-${attr}";
      tests = [ { inherit attr name; } ];
    };

  jobs =
    # pynixd does all of its work without its own Rust (`pynixd_store/native.py`).
    guest.apart {
      job = "without-rust";
      of = [
        "differential"
        "functional"
        "root"
        "unit"
      ];
      alone = [
        "functional"
        "root"
      ];
      name = "Tests without pynixd's own Rust";
      env.PYNIXD_NATIVE = "0";
      pytestArguments = guest.withoutTheNestedVm;
      timeoutMinutes = 60;
    }
    // {
      # Builders launched on demand through vivarium's cloud API, in the Nix
      # sandbox: UML guests need user namespaces and no /dev/kvm. nixidae/nixidae#1198.
      # About 9 minutes of guest time; the UML kernel comes from the cache or is built first.
      provisioning = guest.sandboxed {
        artifact = "pynixd-provisioning";
        tests = [
          {
            attr = "provisioning";
            name = "Provision, interrupt, crash and restart builders";
          }
          {
            attr = "provisioning-ec2";
            name = "Boot an EC2 builder with no Nix from its user data";
          }
          {
            attr = "provisioning-gha";
            name = "Run a GitHub Actions job as a builder";
          }
        ];
      };

      provisioning-kubernetes = kubernetes "provisioning-kubernetes" "Run a Kubernetes pod as a builder";
      provisioning-kubernetes-managed = kubernetes "provisioning-kubernetes-managed" "Build on Kubernetes pods from a managed store";
      provisioning-kubernetes-s3 = kubernetes "provisioning-kubernetes-s3" "Build on Kubernetes pods from a bucket store on RustFS";
      provisioning-kubernetes-file = kubernetes "provisioning-kubernetes-file" "Build on Kubernetes pods from a bucket store in a directory";

      # Every change to placement, goals, the start or the hand-over passes this one before it lands
      # (nixidae/nixidae#2352). 10 minutes and 3 GiB on a 16-core host.
      upgrade = guest.sandboxed {
        artifact = "pynixd-upgrade";
        timeoutMinutes = 60;
        tests = [
          {
            attr = "upgrade";
            name = "Upgrade pynixd by a switch while it builds";
          }
        ];
      };

      # The NixOS module on a running machine: each mode, and the nix-daemon an operator starts when pynixd hangs
      # (nixidae/nixidae#2365).
      switch = guest.sandboxed {
        artifact = "pynixd-switch";
        timeoutMinutes = 60;
        tests = [
          {
            attr = "switch";
            name = "Switch a machine to pynixd and back";
          }
        ];
      };

      # What a busy machine and a burst of builds do to placement: QEMU guests, for a processor count of their own.
      # nixidae/nixidae#2023.
      busy-machine = guest.sandboxed {
        artifact = "pynixd-busy-machine";
        timeoutMinutes = 45;
        ghanix.openKvm.enable = true;
        tests = [
          {
            attr = "busy-machine";
            name = "Build on a machine that other work keeps busy";
          }
        ];
      };

      # The functional suite again, each store pynixd manages on a PostgreSQL server under a lease: the database of
      # an HA pair (`tests/_conftest/postgres.py`). Run by hand only, the lane held 63 failures that no run saw
      # (nixidae/nixidae#2093). On the runner itself, 67 tests fail for want of NixOS (nixidae/nixidae#2332).
      postgres-lease = guest.suites {
        name = "Functional tests on PostgreSQL with a lease";
        arguments = "--only functional";
        env = {
          PYNIXD_STORE_DATABASE = "postgres-lease";
          # Not `check`: the times in `tests/slow.toml` are those of a SQLite store.
          PYNIXD_SLOW = "1";
        };
        artifact = "pynixd-postgres-lease";
        timeoutMinutes = 90;
      };

      extended = pinned.divertedJob {
        runs-on = "ubuntu-latest";
        timeout-minutes = 120;
        steps = [
          {
            name = "Generate SSH key for ssh-ng:// tests";
            run = ''
              mkdir -p ~/.ssh
              ssh-keygen -t ed25519 -f ~/.ssh/id_ed25519 -N "" -q
            '';
          }
        ]
        ++ lib.concatLists (
          lib.mapAttrsToList (
            name: suite:
            [
              {
                name = "Extended ${name} tests";
                run = "nix develop --impure --file shell.nix --command pytest ${suite.path} ${lib.escapeShellArgs suite.args} -m extended";
              }
            ]
            ++ map (lane: {
              name = "Extended ${name} tests on ${lane}";
              # A red lane says nothing about the next one.
              "if" = "\${{ !cancelled() }}";
              run = "nix develop --impure --file . internal.laneShells.${lane} --command pytest ${suite.path} ${lib.escapeShellArgs suite.args} -m extended";
            }) (suite.lanes or [ ])
          ) suites
        )
        ++ [
          # The step output holds a failed test's name and nothing else.
          (ghalib.steps.uploadArtifact {
            name = "Keep the per-test logs of a red run";
            artifactName = "pynixd-logs-extended";
            path = "/tmp/pynixd-logs";
            cond = "failure()";
          })
        ];
      };
    };
in
{
  name = "extended";

  on = {
    schedule = [ { cron = "41 2 * * *"; } ];
    workflow_dispatch.inputs.select = {
      description = "Jobs to run, comma-separated; empty runs everything";
      required = false;
      type = "string";
      default = "";
    };
  };

  jobs = lib.mapAttrs selectable jobs // {
    inherit (pinned.jobs) cases;
  };
}
