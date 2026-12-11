-- A second, synthetic mission database: the command log, joined with telemetry in notebooks (lakekit.attach(con, 'ops')).
-- Runs when the PostgreSQL volume is created; ./lake.sh up also applies it to an existing volume. Throwaway demo password.
SELECT 'CREATE ROLE ops_reader LOGIN PASSWORD ''ops-demo''' WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'ops_reader')\gexec
SELECT 'CREATE DATABASE mission_ops' WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'mission_ops')\gexec
\connect mission_ops
-- One command every 47 minutes over the last 30 days, on a fixed UTC grid, so the log always covers the lake's history
-- and a given command keeps its time. Heater, attitude, comms and memory-dump commands in rotation; every 37th rejected.
CREATE OR REPLACE VIEW commands AS
SELECT g AS cmd_id, to_timestamp(g * 2820) AT TIME ZONE 'UTC' AS sent_at,
       (ARRAY['PWR_HTR_ENABLE', 'PWR_HTR_DISABLE', 'ADCS_SET_MODE', 'COMM_TX_ENABLE', 'CDH_DUMP_MEM'])[1 + g % 5] AS mnemonic,
       CASE WHEN g % 5 = 2 THEN 'ACTIVE' ELSE '' END AS args,
       (ARRAY['ops_a', 'ops_b', 'ops_c'])[1 + g % 3] AS operator,
       CASE WHEN g % 37 = 0 THEN 'REJECTED' ELSE 'ACCEPTED' END AS result
FROM generate_series(floor(extract(epoch FROM now() - interval '30 days') / 2820)::bigint,
                     floor(extract(epoch FROM now()) / 2820)::bigint) g;
GRANT CONNECT ON DATABASE mission_ops TO ops_reader;
GRANT SELECT ON commands TO ops_reader;
