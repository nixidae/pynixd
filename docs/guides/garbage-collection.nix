{
  services.pynixd.settings = {
    gc_high_watermark = 0.85;

    stores.local = {
      gc_max_age = 7 * 24 * 3600;
      gc_min_life = 6 * 3600;
      gc_target_usage = 0.75;
      gc_allow_execute = true;
    };
  };
}
