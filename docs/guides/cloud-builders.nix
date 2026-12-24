{
  networking.firewall.allowedTCPPorts = [ 2235 ];

  services.pynixd.settings = {
    # The machines connect to pynixd here.
    reverse_acceptor = {
      enabled = true;
      port = 2235;
      authorized_builder_keys = [ ];
    };

    provisioning = {
      provider = "ec2";
      acceptor_host = "pynixd.example.org";
      acceptor_port = 2235;

      ec2 = {
        region = "eu-north-1";
        profile = "pynixd";
        templates.graviton = {
          arch = "aarch64";
          instance_types = [
            "c8g.4xlarge"
            "c7g.4xlarge"
          ];
          root_gib = 100;
        };
      };

      pools = [
        {
          name = "arm";
          template = "graviton";
          systems = [ "aarch64-linux" ];
          features = [
            "benchmark"
            "big-parallel"
          ];
          max_instances = 2;
          slots = 4;
        }
      ];
    };
  };
}
