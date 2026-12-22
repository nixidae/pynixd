{
  services.pynixd.settings.stores = {
    local = {
      gc_max_age = 24 * 3600;
      gc_target_usage = 0.75;
      gc_allow_execute = true;
    };

    cold = {
      type = "s3-binary-cache";
      bucket = "example-nix-store";
      region = "eu-north-1";
      secret_key = "/var/lib/pynixd/cache.secret";
      gc_cold = true;
    };
  };

  systemd.services.pynixd.environment.AWS_SHARED_CREDENTIALS_FILE = "/var/lib/pynixd/aws-credentials";
}
