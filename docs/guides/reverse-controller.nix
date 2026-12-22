{
  networking.firewall.allowedTCPPorts = [ 2235 ];

  services.pynixd.settings.reverse_acceptor = {
    enabled = true;
    port = 2235;
    authorized_builder_keys = [ "/etc/pynixd/builders/laptop.pub" ];
  };

  environment.etc."pynixd/builders/laptop.pub".text = ''
    ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAILQ/xeu1Cjr9pt4cw8OgXL3aHybH/3Ui1JI/e8XNpUNf
  '';
}
