{
  services.pynixd.settings = {
    gc_high_watermark = 0.9;

    stores.local = {
      bucket_capacity = "500GiB";
      gc_max_age = 30 * 24 * 3600;
      gc_target_usage = 0.8;
      gc_allow_execute = true;
    };
  };
}
