{
  services.pynixd = {
    mode = "replace";
    fallback = true;
    settings = {
      stores.local.managed = true;
    };
  };
}
