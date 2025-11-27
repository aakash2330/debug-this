CREATE TABLE IF NOT EXISTS trades (
  ts TIMESTAMPTZ NOT NULL,
  symbol TEXT NOT NULL,
  price NUMERIC(18,8) NOT NULL,
  size  NUMERIC(18,8) NOT NULL
);

-- only call create_hypertable if it's not already a hypertable
DO $$
BEGIN
  IF NOT EXISTS (
    SELECT 1
    FROM timescaledb_information.hypertables
    WHERE hypertable_name = 'trades'
  ) THEN
    PERFORM create_hypertable('trades', 'ts', chunk_time_interval => interval '1 hour');
  END IF;
END$$;
-- Add migration script here
