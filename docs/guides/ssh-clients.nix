{
  services.pynixd.settings = {
    ssh_host = "";
    ssh_port = 2234;
    ssh_host_key = "/var/lib/pynixd/ssh_host_key";
    ssh_admin_keys = [ "/etc/pynixd/admins.pub" ];
    ssh_user_keys = [ "/etc/pynixd/users.pub" ];
  };

  environment.etc = {
    "pynixd/admins.pub".text = "ssh-ed25519 AAAA... alice";
    "pynixd/users.pub".text = "ssh-ed25519 AAAA... ci";
  };

  networking.firewall.allowedTCPPorts = [ 2234 ];
}
