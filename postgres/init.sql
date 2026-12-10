-- Runs once, when the PostgreSQL volume is first created.
-- Throwaway demo passwords. Production uses OAuth tokens or at least vaulted secrets.
CREATE ROLE lake_writer LOGIN PASSWORD 'writer-demo';   -- lakectl and the dbt deploy job
CREATE ROLE lake_reader LOGIN PASSWORD 'reader-demo';   -- analysts, notebooks, tile service, MCP
CREATE ROLE analyst1    LOGIN PASSWORD 'analyst1-demo'; -- owner of one personal DuckLake

-- The shared DuckLake catalog. Only lake_writer can change it.
CREATE DATABASE lake OWNER lake_writer;
-- analyst1's personal DuckLake catalog (D14: own database + own prefix, shared lake attached read-only)
CREATE DATABASE lake_analyst1 OWNER analyst1;

\connect lake
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
GRANT USAGE ON SCHEMA public TO lake_reader;
ALTER SCHEMA public OWNER TO lake_writer;
-- every catalog table lake_writer creates later is readable, never writable, by lake_reader
ALTER DEFAULT PRIVILEGES FOR ROLE lake_writer IN SCHEMA public GRANT SELECT ON TABLES TO lake_reader;
