# Two pynixd instances on one store: a bucket store whose database is on
# PostgreSQL, the HA shape of `docs/design/upgrade-handover.md`, "The lease".
#
# `a` and `b` have the same configuration; `db` runs PostgreSQL and RustFS.
# Each phase ends the holder of the lease in one way and checks the fence that
# must hold. `control = true` turns the fence under test off in `pause` and
# `partition`, and those phases then assert the outcome the fence prevents (a
# stale write lands; two instances are ready): `internal.tests.ha-lease-control`.
#
# `nix run --file . internal.tests.ha-lease.driver -- --out <abs>`.
{
  pkgs,
  lib ? pkgs.lib,
  package,
  vivariumLib,
  control ? false,
}:

let
  ha = import ./shared.nix { inherit pkgs lib package; };
in
vivariumLib.mkTest {
  name = if control then "pynixd-ha-lease-control" else "pynixd-ha-lease";
  backend = "uml";

  pythonPath = [
    ../../daemon/helpers
    ../../provisioning
    ../../ha_lease
  ];

  defaults = vivariumLib.settingsClosure;
  settings = {
    inherit control;
    inherit (ha) lease httpPort;
  };

  nodes.a = ha.pynixdNode { address = "10.9.0.1"; };
  nodes.b = ha.pynixdNode { address = "10.9.0.2"; };
  nodes.db = ha.dbNode;

  # A hub, so `partition` can cut the holder off.
  segments.fleet.hub = true;

  phases.standby = {
    script = ../../ha_lease/standby.py;
    after = [ "boot" ];
    description = "one instance holds the lease and is ready; the other waits and is not";
  };
  phases.kill = {
    script = ../../ha_lease/kill.py;
    after = [ "standby" ];
    description = "SIGKILL of the holder: the other takes over and reads what the first added";
  };
  phases.release = {
    script = ../../ha_lease/release.py;
    after = [ "kill" ];
    description = "a clean stop of the holder releases the lease: the other takes over in less than its ttl";
  };
  phases.pause = {
    script = ../../ha_lease/pause.py;
    after = [ "release" ];
    description = "a frozen holder wakes after a takeover: its next write fails in the database";
  };
  phases.partition = {
    script = ../../ha_lease/partition.py;
    after = [ "pause" ];
    description = "the holder loses PostgreSQL: it stops by its local deadline, and the other takes over";
  };
  phases.frozen-writer = {
    script = ../../ha_lease/frozen_writer.py;
    after = [ "partition" ];
    description = "a holder frozen inside a write transaction: the take ends that backend and the other takes over";
  };
  phases.opening = {
    script = ../../ha_lease/opening.py;
    after = [ "frozen-writer" ];
    description = "a new holder's store open waits: its port answers /healthz 200 and /readyz 503 meanwhile";
  };
  phases.handover = {
    script = ../../ha_lease/handover.py;
    after = [ "opening" ];
    description = "a reload of the holder: the hand-over is refused for the lease and a restart runs; never two holders";
  };
}
