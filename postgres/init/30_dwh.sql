-- DWH: 14 dimensions (copied from STG with the same keys) and 6 facts.
-- Also creates the empty "mart" schema (the semantic layer, built later by dbt).
\connect jobpulse_dwh

CREATE SCHEMA IF NOT EXISTS dwh;
CREATE SCHEMA IF NOT EXISTS mart;

\set sch dwh
\i /docker-entrypoint-initdb.d/lib/dims.sql
\i /docker-entrypoint-initdb.d/lib/seed_unknown.sql
\i /docker-entrypoint-initdb.d/lib/facts.sql
