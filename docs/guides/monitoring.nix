{
  services.pynixd = {
    metrics = {
      enable = true;
      port = 9099;
    };

    settings = {
      log_level = "INFO";
      tracing.endpoint = "http://127.0.0.1:4318/v1/traces";
    };
  };

  services.prometheus = {
    enable = true;
    scrapeConfigs = [
      {
        job_name = "pynixd";
        static_configs = [ { targets = [ "127.0.0.1:9099" ]; } ];
      }
    ];
  };
}
