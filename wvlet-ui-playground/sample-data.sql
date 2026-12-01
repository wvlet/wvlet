-- Generates the made-up files that the "Files from URLs" example reads from
-- https://wvlet.org/wvlet/playground/data/. Run from this folder: duckdb < sample-data.sql
-- PlaygroundTableGenerator (wvlet-engine) writes the Iceberg table, public/data/repairs
set threads = 1;

copy (
  select
    i + 1 as ride_id,
    timestamp '2026-01-01' + to_seconds((i * 7919) % (181 * 86400)) as started_at,
    (hash(i) % 5 + 1)::int as station_id,
    ['classic', 'electric', 'cargo'][(hash(i, 1) % 3 + 1)::int] as bike_type,
    (3 + hash(i, 2) % 42)::int as minutes,
    round(0.5 + (hash(i, 3) % 900) / 100.0, 2)::double as distance_km
  from range(20000) t(i)
  order by i
) to 'public/data/rides.parquet' (format parquet, compression snappy);

copy (
  select * from (values
    (1, 'Harbor',  {'city': 'Seattle', 'zone': 'A'}, ['ferry', 'cafe']),
    (2, 'Market',  {'city': 'Seattle', 'zone': 'B'}, ['food', 'shops', 'cafe']),
    (3, 'Museum',  {'city': 'Seattle', 'zone': 'A'}, ['art']),
    (4, 'Campus',  {'city': 'Bellevue', 'zone': 'C'}, ['library', 'cafe']),
    (5, 'Lakeside', {'city': 'Bellevue', 'zone': 'C'}, ['park', 'beach'])
  ) as t(id, name, location, tags)
) to 'public/data/stations.json' (format json, array true);

copy (
  select * from (values ('classic', 1.00, 0.10), ('electric', 1.50, 0.25), ('cargo', 3.00, 0.40))
    as t(bike_type, unlock_fee, per_minute)
) to 'public/data/prices.csv' (format csv, header);
