BEGIN;

SELECT pg_catalog.set_config(name, '0', true) FROM pg_settings
			WHERE name IN ('statement_timeout', 'idle_in_transaction_session_timeout', 'transaction_timeout');

SET LOCAL lock_timeout = '3s';

LOCK TABLE "golden_user" IN EXCLUSIVE MODE;

SELECT COUNT(*) FROM "golden_user" WHERE "geo" = $1;
-- args: "eu"

SELECT COUNT(*) FROM pg_class WHERE relname = $1 AND relkind = 'r'
		AND NOT relispartition AND relnamespace = pg_catalog.current_schema()::pg_catalog.regnamespace::pg_catalog.oid;
-- args: "golden_user_geo_eu"

DROP TABLE IF EXISTS "golden_user_geo_eu";

COMMIT;
