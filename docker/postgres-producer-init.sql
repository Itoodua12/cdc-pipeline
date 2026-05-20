-- Runs once on first container start. Creates the Debezium replication user
-- with the minimum privileges it needs to read the outbox table via logical
-- replication.

CREATE USER debezium WITH REPLICATION ENCRYPTED PASSWORD 'debezium';

GRANT CONNECT ON DATABASE orders_db TO debezium;
GRANT USAGE ON SCHEMA public TO debezium;
GRANT CREATE ON SCHEMA public TO debezium;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO debezium;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO debezium;

-- Required for Debezium to manage its publication.
GRANT CREATE ON DATABASE orders_db TO debezium;
