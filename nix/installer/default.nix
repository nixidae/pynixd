# pynixd as a tarball that unpacks into /nix: nixidae/nixidae#1365.
#
# `tar -x -C /` puts the closure at /nix/store and the installer at
# /nix/.pynixd/install. The installer registers the closure, makes the default
# profile and starts pynixd with no nix-daemon under it.
#
# zstd on Linux, xz on darwin: macOS's own tar (bsdtar 3.5.3, libarchive
# 3.7.4, macOS 15 to 27) reads xz and not zstd, and a stock Mac has no zstd.
#
# Store paths are written in place, not under a directory to copy from as in
# Nix's own tarball (`packaging/binary-tarball.nix`): a CI runner unpacks once,
# and a copy doubles the time.
{
  pkgs,
  lib ? pkgs.lib,
  package,
  nix,
}:

let
  inherit (pkgs.stdenv.hostPlatform) system;

  python = "${package.venv}/lib/venv/bin/python";

  # `install.py`'s `LAUNCHD_LABEL`.
  launchdLabel = "org.nixidae.pynixd";

  profile = pkgs.buildEnv {
    name = "pynixd-profile";
    paths = [
      package
      nix
      pkgs.cacert
    ];
  };

  # launchd's job on darwin. `wait4path`, as Nix's own plist does: at boot launchd
  # starts the job before the /nix volume is mounted. No socket activation: pynixd
  # reads systemd's descriptors only, so it binds the socket itself, and
  # `install.py` waits for it.
  launchdJob = pkgs.writeTextDir "${launchdLabel}.plist" ''
    <?xml version="1.0" encoding="UTF-8"?>
    <!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
    <plist version="1.0">
    <dict>
      <key>Label</key>
      <string>${launchdLabel}</string>
      <key>ProgramArguments</key>
      <array>
        <string>/bin/sh</string>
        <string>-c</string>
        <string>/bin/wait4path /nix/store &amp;&amp; exec ${lib.getExe package} daemon</string>
      </array>
      <key>EnvironmentVariables</key>
      <dict>
        <key>PYNIXD_CONFIG</key>
        <string>/etc/pynixd/pynixd.json</string>
        <key>PATH</key>
        <string>${nix}/bin:${pkgs.coreutils}/bin:/usr/bin:/bin:/usr/sbin:/sbin</string>
      </dict>
      <key>RunAtLoad</key>
      <true/>
      <key>KeepAlive</key>
      <true/>
      <key>StandardErrorPath</key>
      <string>/var/log/pynixd.log</string>
      <key>StandardOutPath</key>
      <string>/var/log/pynixd.log</string>
      <key>SoftResourceLimits</key>
      <dict>
        <key>NumberOfFiles</key>
        <integer>1048576</integer>
      </dict>
    </dict>
    </plist>
  '';

  # The units, as files. Not the NixOS module's: that one is NixOS options, and
  # a machine without NixOS needs the unit text itself.
  systemdUnits = pkgs.runCommand "pynixd-units" { } ''
    mkdir -p $out
    cat > $out/pynixd.socket <<'EOF'
    [Unit]
    Description=pynixd socket
    Before=multi-user.target
    RequiresMountsFor=/nix/store

    [Socket]
    ListenStream=/nix/var/nix/daemon-socket/socket
    SocketMode=0666

    [Install]
    WantedBy=sockets.target
    EOF
    cat > $out/pynixd.service <<'EOF'
    [Unit]
    Description=pynixd - the Nix daemon of this machine
    Requires=pynixd.socket
    After=pynixd.socket
    RequiresMountsFor=/nix/store

    [Service]
    Type=notify
    ExecStart=${lib.getExe package} daemon
    Environment=PYNIXD_CONFIG=/etc/pynixd/pynixd.json
    Environment=PATH=${nix}/bin:${pkgs.coreutils}/bin:${treePrograms}
    RuntimeDirectory=pynixd
    Restart=on-failure
    RestartSec=5s
    # A cgroup per build, below pynixd's own (`pynixd_store/builder/cgroup.py`).
    Delegate=yes
    KillMode=mixed
    # nix-daemon.service's own limits: a build inherits them. A virtual machine test's virtiofsd holds
    # a descriptor per inode, and a GitHub runner's default of 65536 is too few.
    LimitNOFILE=1048576
    TasksMax=1048576

    [Install]
    WantedBy=multi-user.target
    EOF
  '';

  # What packs a tree of `impure-cache` for a bucket (`pynixd_store/builder/tree_bucket.py`).
  treePrograms = lib.makeBinPath [
    pkgs.curl
    pkgs.gnutar
    pkgs.zstd
  ];

  units = if pkgs.stdenv.hostPlatform.isDarwin then launchdJob else systemdUnits;

  installer = pkgs.runCommand "pynixd-installer" { } ''
    mkdir -p $out/bin
    { echo "#!${python} -I"; cat ${./install.py}; } > $out/bin/pynixd-install
    chmod +x $out/bin/pynixd-install
  '';

  # `install.py --idle-poweroff`: a builder's own guard against a controller that never ends it.
  idleGuard = pkgs.runCommand "pynixd-idle-guard" { } ''
    mkdir -p $out/bin
    { echo "#!${python} -I"; cat ${./idle_guard.py}; } > $out/bin/pynixd-idle-guard
    chmod +x $out/bin/pynixd-idle-guard
  '';

  # `install.py --spot-notice`: a remembered store stops cleanly at the spot notice.
  spotNotice = pkgs.runCommand "pynixd-spot-notice" { } ''
    mkdir -p $out/bin
    { echo "#!${python} -I"; cat ${./spot_notice.py}; } > $out/bin/pynixd-spot-notice
    chmod +x $out/bin/pynixd-spot-notice
  '';

  # `install.py --record-built`, and the program that pushes what it notes.
  recordBuilt = pkgs.runCommand "pynixd-record-built" { } ''
    mkdir -p $out/bin
    { echo "#!${python} -IS"; cat ${./record_built.py}; } > $out/bin/pynixd-record-built
    chmod +x $out/bin/pynixd-record-built
  '';
  push = pkgs.runCommand "pynixd-push" { } ''
    mkdir -p $out/bin
    { echo "#!${python} -I"; cat ${./push.py}; } > $out/bin/pynixd-push
    chmod +x $out/bin/pynixd-push
  '';

  # Everything the tarball brings, as one path that `install.py` makes a garbage collector root.
  roots = pkgs.linkFarm "pynixd-installed" {
    inherit
      installer
      profile
      push
      units
      ;
    idle-guard = idleGuard;
    record-built = recordBuilt;
    spot-notice = spotNotice;
  };

  manifest = builtins.toJSON {
    inherit
      nix
      profile
      units
      roots
      ;
    idle_guard = "${idleGuard}/bin/pynixd-idle-guard";
    spot_notice = "${spotNotice}/bin/pynixd-spot-notice";
    record_built = "${recordBuilt}/bin/pynixd-record-built";
    # The path and not the package: the job that pushes substitutes it.
    cachix = builtins.unsafeDiscardStringContext "${lib.getBin pkgs.cachix}";
    inherit (pkgs) cacert;
  };

  closure = pkgs.closureInfo {
    rootPaths = [ roots ];
  };

  compression =
    if pkgs.stdenv.hostPlatform.isDarwin then
      {
        extension = "xz";
        tool = pkgs.xz;
        command = "xz -T0 -6";
      }
    else
      {
        extension = "zst";
        tool = pkgs.zstd;
        command = "zstd -T0 -19";
      };
  fileName = "pynixd-${system}.tar.${compression.extension}";

  tarball =
    pkgs.runCommand "pynixd-tarball-${package.name}-${system}"
      {
        nativeBuildInputs = [ compression.tool ];
        passAsFile = [ "manifest" ];
        inherit manifest;
        passthru = {
          inherit
            installer
            idleGuard
            spotNotice
            profile
            units
            closure
            ;
          inherit fileName;
        };
      }
      ''
        # A venv without `pynixd_native` still works, on the fallback that took 41 s to hash a Chromium tree
        # (nixidae/nixidae#2153), so nothing else would notice it.
        ${python} -c 'import sys; from pynixd_store import native; sys.exit(native.backend() != "native")'
        mkdir -p top/nix/.pynixd
        cp ${closure}/registration top/nix/.pynixd/reginfo
        cp "$manifestPath" top/nix/.pynixd/manifest.json
        ln -s ${installer}/bin/pynixd-install top/nix/.pynixd/install
        ln -s ${idleGuard}/bin/pynixd-idle-guard top/nix/.pynixd/idle-guard
        ln -s ${push}/bin/pynixd-push top/nix/.pynixd/push
        mkdir -p $out
        # A store path has no write bit, and a program that packs one reads the mode: with 0644 here,
        # nix2container's digest of a layer differed from the one another machine gave the same paths.
        tar -c \
          --sort=name \
          --owner=0 --group=0 --numeric-owner --mode=a-w \
          --mtime='@1' \
          --hard-dereference \
          -C top nix/.pynixd \
          -C / $(sed 's,^/,,' ${closure}/store-paths) \
          | ${compression.command} > $out/${fileName}
      '';
in
tarball
