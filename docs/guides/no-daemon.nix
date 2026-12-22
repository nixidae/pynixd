{
  services.pynixd = {
    mode = "replace";
    fallback = true;
    settings = {
      stores.local.managed = true;
      pressure.build_cgroup = "/sys/fs/cgroup/system.slice/pynixd.service";
    };
  };
}
