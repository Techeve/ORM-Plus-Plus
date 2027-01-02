BEGIN;

SELECT pg_catalog.set_config(name, '0', true) FROM pg_settings
			WHERE name IN ('statement_timeout', 'idle_in_transaction_session_timeout', 'transaction_timeout');

SET LOCAL lock_timeout = '3s';

SELECT pg_catalog.pg_advisory_xact_lock($1);
-- args: 8836011114828956169

LOCK TABLE "golden_order_events" IN EXCLUSIVE MODE;

CREATE TABLE "golden_order_events_geo_eu" (LIKE "golden_order_events" INCLUDING DEFAULTS INCLUDING CONSTRAINTS) TABLESPACE "eu_space";

ALTER TABLE "golden_order_events_geo_eu" ADD CONSTRAINT "ck_golden_order_events_geo_eu_geo" CHECK ("geo" = 'eu');

WITH moved AS (DELETE FROM "golden_order_events_geo_default" WHERE "geo" = 'eu' RETURNING *) INSERT INTO "golden_order_events_geo_eu" SELECT * FROM moved;

SET LOCAL default_tablespace = 'eu_space'; ALTER TABLE "golden_order_events" ATTACH PARTITION "golden_order_events_geo_eu" FOR VALUES IN ('eu'); SET LOCAL default_tablespace = '';

ALTER TABLE "golden_order_events_geo_eu" DROP CONSTRAINT IF EXISTS "ck_golden_order_events_geo_eu_geo";

COMMIT;
