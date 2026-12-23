{
  services.pynixd.settings.stores = {
    big = {
      type = "ssh-subprocess";
      host = "big.example.org";
      username = "builder";
      client_keys = [ "/root/.ssh/id_ed25519" ];
      host_public_key = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIDUTB5DsOKftQA/hIRGKf3XbNfOzhUMv6TmIFY6ICNGx";
      systems = [
        "x86_64-linux"
        "i686-linux"
      ];
      system_features = [
        "big-parallel"
        "kvm"
      ];
    };

    arm = {
      type = "ssh-subprocess";
      host = "arm.example.org";
      username = "builder";
      client_keys = [ "/root/.ssh/id_ed25519" ];
      known_hosts = "/etc/ssh/ssh_known_hosts";
      systems = [ "aarch64-linux" ];
      last_resort = true;
    };
  };
}
