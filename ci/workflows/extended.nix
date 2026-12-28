# The extended set on a schedule (nixidae/nixidae#1247): each suite that
# `tests/suites.toml` flags, with `-m extended`. A push runs the standard set
# (`tests.nix`). nixidae renders this to `.github/workflows/pynixd-extended.yml`.
#
# Host pytest, as `tests.nix` runs it. `root` needs a root user and runs in the
# guest driver only (`internal.tests.guest-extended`). A suite's `lanes` run it
# again in that lane's shell (`internal.laneShells`, nixidae/nixidae#1249).
{
  lib,
  ghalib,
}:
let
  pinned = import ./pinned.nix { inherit lib ghalib; };
  # Guests in the Nix sandbox, which read nothing of the machine's daemon.
  inherit (import ./bootstrap.nix { inherit lib; }) divertedStores;

  suites = lib.filterAttrs (
    _: suite: (suite.extended or false) && (suite.user or "tester") != "root"
  ) (builtins.fromTOML (builtins.readFile ../../tests/suites.toml));

  # The step output holds a failed test's name and nothing else.
  keepLogs =
    job:
    ghalib.steps.uploadArtifact {
      name = "Keep the per-test logs of a red run";
      artifactName = "pynixd-logs-${job}";
      path = "/tmp/pynixd-logs";
      cond = "failure()";
    };

  kubernetes = suffix: name: {
    runs-on = "ubuntu-latest";
    timeout-minutes = 90;
    ghanix = divertedStores;
    steps = [
      {
        inherit name;
        run = "nix build --file . internal.tests.provisioning-kubernetes${suffix} --no-link --print-build-logs";
      }
    ];
  };
in
{
  name = "extended";

  on = {
    schedule = [ { cron = "41 2 * * *"; } ];
    workflow_dispatch = null;
  };

  jobs.cases = pinned.jobs.cases;

  # Builders launched on demand through vivarium's cloud API, in the Nix
  # sandbox: UML guests need user namespaces and no /dev/kvm. nixidae/nixidae#1198.
  # About 9 minutes of guest time; the UML kernel comes from the cache or is built first.
  jobs.provisioning = {
    runs-on = "ubuntu-latest";
    timeout-minutes = 90;
    ghanix = divertedStores;
    steps = [
      {
        name = "Provision, interrupt, crash and restart builders";
        run = "nix build --file . internal.tests.provisioning --no-link --print-build-logs";
      }
      {
        name = "Boot an EC2 builder with no Nix from its user data";
        run = "nix build --file . internal.tests.provisioning-ec2 --no-link --print-build-logs";
      }
      {
        name = "Run a GitHub Actions job as a builder";
        run = "nix build --file . internal.tests.provisioning-gha --no-link --print-build-logs";
      }
    ];
  };

  # A job for each Kubernetes test: the first one alone ran for 52 minutes and had not ended
  # (nixidae/nixidae#1860), and a red one does not hide the others.
  jobs.provisioning-kubernetes = kubernetes "" "Run a Kubernetes pod as a builder";
  jobs.provisioning-kubernetes-managed = kubernetes "-managed" "Build on Kubernetes pods from a managed store";
  jobs.provisioning-kubernetes-s3 = kubernetes "-s3" "Build on Kubernetes pods from a bucket store on RustFS";
  jobs.provisioning-kubernetes-file = kubernetes "-file" "Build on Kubernetes pods from a bucket store in a directory";

  # What a busy machine and a burst of builds do to placement: QEMU guests, for a processor count of their own.
  # nixidae/nixidae#2023.
  jobs.busy-machine = {
    runs-on = "ubuntu-latest";
    timeout-minutes = 45;
    ghanix = lib.mkMerge [
      divertedStores
      { openKvm.enable = true; }
    ];
    steps = [
      {
        name = "Build on a machine that other work keeps busy";
        run = "nix build --file . internal.tests.busy-machine --no-link --print-build-logs";
      }
    ];
  };

  # The functional suite again, each store pynixd manages on a PostgreSQL server under a lease: the database of
  # an HA pair (`tests/_conftest/postgres.py`). Run by hand only, the lane held 63 failures that no run saw
  # (nixidae/nixidae#2093). 16 min in a container guest on a 16-core host.
  jobs.postgres-lease = pinned.divertedJob {
    runs-on = "ubuntu-latest";
    timeout-minutes = 90;
    steps = [
      {
        name = "Generate SSH key for ssh-ng:// tests";
        run = ''
          mkdir -p ~/.ssh
          ssh-keygen -t ed25519 -f ~/.ssh/id_ed25519 -N "" -q
        '';
      }
      {
        name = "Functional tests on PostgreSQL with a lease";
        run = "nix develop --impure --file shell.nix --command env PYNIXD_STORE_DATABASE=postgres-lease pytest tests/functional";
      }
      (keepLogs "postgres-lease")
    ];
  };

  jobs.extended = pinned.divertedJob {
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
            run = "nix develop --impure --file shell.nix --command pytest ${suite.path} -m extended";
          }
        ]
        ++ map (lane: {
          name = "Extended ${name} tests on ${lane}";
          # A red lane says nothing about the next one.
          "if" = "\${{ !cancelled() }}";
          run = "nix develop --impure --file . internal.laneShells.${lane} --command pytest ${suite.path} -m extended";
        }) (suite.lanes or [ ])
      ) suites
    )
    ++ [ (keepLogs "extended") ];
  };
}
