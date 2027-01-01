BEGIN;

SELECT pg_catalog.set_config(name, '0', true) FROM pg_settings
			WHERE name IN ('statement_timeout', 'idle_in_transaction_session_timeout', 'transaction_timeout');

SET LOCAL lock_timeout = '3s';

LOCK TABLE "golden_user" IN EXCLUSIVE MODE;

CREATE TABLE "golden_user_geo_eu" (LIKE "golden_user" INCLUDING DEFAULTS INCLUDING CONSTRAINTS) TABLESPACE "eu_space";

ALTER TABLE "golden_user_geo_eu" ADD CONSTRAINT "ck_golden_user_geo_eu_geo" CHECK ("geo" = 'eu');

WITH moved AS (DELETE FROM "golden_user_geo_default" WHERE "geo" = 'eu' RETURNING *) INSERT INTO "golden_user_geo_eu" SELECT * FROM moved;

SET LOCAL default_tablespace = 'eu_space'; ALTER TABLE "golden_user" ATTACH PARTITION "golden_user_geo_eu" FOR VALUES IN ('eu'); SET LOCAL default_tablespace = '';

ROLLBACK;
