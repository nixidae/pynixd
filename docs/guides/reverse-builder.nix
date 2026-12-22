{
  services.pynixd.settings.reverse_initiator = {
    enabled = true;
    acceptor_host = "controller.example.org";
    acceptor_port = 2235;
    store_id = "laptop";
    systems = [ "x86_64-linux" ];
    system_features = [ "big-parallel" ];
    max_jobs = 4;
    server_host_key_paths = [ "/var/lib/pynixd/builder_key" ];
    controller_keys = [ "/etc/pynixd/controller.pub" ];
  };

  environment.etc."pynixd/controller.pub".text = ''
    ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIPjSePWN+gklxKMqDc7N5A0chaPs3d86neOHlp5pgDKn
  '';
}
