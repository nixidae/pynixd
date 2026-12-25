{
  services.pynixd = {
    mode = "replace";
    settings.stores.local = {
      managed = true;
      postgres.conninfo = "host=db.example.org dbname=pynixd user=pynixd passfile=/var/lib/pynixd/pgpass";
    };
  };
}
