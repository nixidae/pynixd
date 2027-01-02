{
  nix.settings.secret-key-files = [ "/var/lib/pynixd/cache.secret" ];

  services.pynixd.settings = {
    http_host = "127.0.0.1";
    http_port = 8080;
  };

  services.nginx = {
    enable = true;
    virtualHosts."cache.example.org" = {
      enableACME = true;
      forceSSL = true;
      locations."/" = {
        proxyPass = "http://127.0.0.1:8080";
        # With HTTP/1.0 a broken download under /zstd looks complete.
        extraConfig = "proxy_http_version 1.1;";
      };
    };
  };

  security.acme = {
    acceptTerms = true;
    defaults.email = "admin@example.org";
  };

  networking.firewall.allowedTCPPorts = [
    80
    443
  ];
}
