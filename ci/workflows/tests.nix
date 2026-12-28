# The test workflow, as a value rather than as text.
#
# nixidae renders it to `.github/workflows/pynixd-tests.yml`, with pynixd as
# the working directory of every step. Tests run only in nixidae; pynixd's
# own repository runs no workflow. nixidae/nixidae#4. nixidae's own Pages
# workflow serves the docs at https://nixidae.org/pynixd/.
#
# ghanix is the schema. It takes `lib` and nothing else, which is what lets
# this repository use it while pinning its own nixpkgs.
#
{
  lib,
  ghalib,
}:
let
  pinned = import ./pinned.nix { inherit lib ghalib; };
in
{
  name = "tests";

  on = {
    push.branches = [ "**" ];
    pull_request = null;
  };

  jobs = pinned.jobs // {
    /*
      Nix's own functional suite, against a plain daemon and against pynixd.

      **The verdict is the regression count, and not the failure count.** The
      runner builds the suite twice, once against `nix daemon` and once
      against pynixd, and `compare.py` names the tests that pynixd alone
      fails. A test that fails in both arms is a defect of Nix or of the
      harness, and it must not fail this job: `main:db-migration` is one, it
      wants an older Nix, and issue #45 holds it.

      `pynixd-nixft-<version> all` already ends in that comparison and exits
      non-zero only on a regression, so the job is the program and its exit
      code.

      Measured at pynixd fc88ad6c on a 16-core machine: 3m25s at `JOBS=4` for
      both arms, 170 OK, 36 SKIP, 1 FAIL, 0 regressions. On a runner, in run
      35200463822: **5m07s for the whole job** -- 26 s to build the suite and
      4m30s for both arms. So the cap is a backstop against a hang and not a
      bound on the work, which is what a cap is for.

      `freeDiskSpace` is not needed for room here: the whole work directory
      came to 228 MB, of which 144 MB is the stores of the 205 tests, against
      the 14 GB a runner starts with. ghanix runs it anyway, because a job
      that builds Nix derivations never wants the runner's bundled
      toolchains.

      **`NIXFT_WORK` must be short, and outside `$HOME`.** A store under a
      long path gives a daemon socket over `sun_path`'s 108 bytes, and the
      failure then blames the daemon rather than the path. `$HOME` is mode
      700, and a sandboxed build runs as `nixbld1`, which cannot traverse it:
      seven tests that a plain daemon passes fail there, and a broken control
      arm hides a regression rather than reporting one.

      Issues #11 and #19.
    */
    nix-functional-tests = pinned.divertedJob {
      env = {
        NIXFT_WORK = "/tmp/nixft";
        JOBS = "4";
      };
      runs-on = "ubuntu-latest";
      timeout-minutes = 90;
      steps = [
        # `default` is the suite of the pinned Nix, the one the runner installs.
        {
          name = "Build the suite";
          run = "nix build --file . internal.nixFunctionalTests.default --no-link --print-build-logs";
        }
        {
          name = "Both arms, and the comparison";
          run = "nix run --file . internal.nixFunctionalTests.default -- all";
        }
        # The meson log holds the whole output of every test. The step output
        # holds the tail of the failed ones, which is not enough to tell a
        # defect of pynixd from a defect of the harness -- and the harness is
        # the more common answer of the two.
        {
          name = "Keep the test log of a red run";
          "if" = "failure()";
          uses = "actions/upload-artifact@cf430e030ddbb5b0abf93d22962f4752f3646cd9"; # v7.0.2
          "with" = {
            name = "nixft-logs";
            path = "/tmp/nixft/build/meson-logs";
            retention-days = 7;
            if-no-files-found = "warn";
          };
        }
      ];
    };

    /*
      Every suite, in the guests a developer runs, with the slow tests that a
      run by hand leaves out (`tests/slow.toml`, nixidae/nixidae#1247). `check`
      also fails on a slow test that file lacks.

      Never with pytest on the runner itself. The suites want NixOS around
      them, and 66 tests fail there (nixidae/nixidae#1899). The
      `installer` workflow runs pynixd on the runner's own Ubuntu.
    */
    guests = pinned.divertedJob {
      runs-on = "ubuntu-latest";
      timeout-minutes = 120;
      ghanix = {
        openKvm.enable = true;
        # virtiofsd holds a descriptor per inode a guest knows (nixidae/nixidae#1798).
        limits.enable = true;
      };
      steps = [
        # A container guest lives in a scope of the user's systemd, and each suite wants `io` in it
        # beside `cpu` and `memory` (vivarium's `recipes/suite.py`). Ubuntu delegates no `io` to a user.
        {
          name = "Delegate every cgroup controller to the runner user";
          run = "sudo mkdir -p /etc/systemd/system/user@.service.d; printf '[Service]\\nDelegate=yes\\n' | sudo tee /etc/systemd/system/user@.service.d/delegate.conf; sudo systemctl daemon-reload; sudo systemctl restart user@$(id -u).service; systemd-run --user --scope --quiet -p Delegate=yes sh -c 'cat /sys/fs/cgroup$(cut -d: -f3 /proc/self/cgroup)/cgroup.controllers' | grep -w io";
        }
        {
          name = "Every suite in its guest, slow tests too";
          env.PYNIXD_SLOW = "check";
          # Left out: a build VM in a QEMU guest on a runner, a VM itself. It took from 88 s to over
          # 600 s there, and 13 s on a host with one level less (nixidae/nixidae#2350).
          run = "nix run --file . internal.tests.guest.driver -- --out ./out -- --deselect=tests/root/test_build_vm_users.py::test_a_build_user_builds_in_the_vm_and_owns_what_it_writes";
        }
        (ghalib.steps.uploadArtifact {
          name = "Keep the run's evidence";
          artifactName = "pynixd-guests";
          path = "out";
        })
      ];
    };

    checks = pinned.divertedJob {
      runs-on = "ubuntu-latest";
      timeout-minutes = 45;
      steps = [
        {
          name = "Format, lint, types, docs, the package and pynixd-fuse";
          run = "nix build --file . checks.format checks.lint checks.types checks.docs checks.packagedHelper checks.nixosModule checks.fuse --no-link --print-build-logs";
        }
      ];
    };
  };
}
