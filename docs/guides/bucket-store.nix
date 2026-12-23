{
  services.pynixd.settings = {
    ssh_host = "";
    ssh_port = 2234;
    ssh_host_key = "/var/lib/pynixd/ssh_host_key";
    ssh_admin_keys = [ "/etc/pynixd/clients.pub" ];

    stores = {
      local = {
        type = "local-socket";
        store_path = "/var/lib/pynixd/store";
        bucket = {
          type = "s3-binary-cache";
          bucket = "example-nix-store";
          region = "eu-north-1";
          secret_key = "/var/lib/pynixd/cache.secret";
        };
      };

      builder = {
        type = "ssh-subprocess";
        host = "builder.example.org";
        username = "builder";
        client_keys = [ "/root/.ssh/id_ed25519" ];
        systems = [ "x86_64-linux" ];
      };
    };
  };

  systemd.services.pynixd.environment.AWS_SHARED_CREDENTIALS_FILE = "/var/lib/pynixd/aws-credentials";
}
