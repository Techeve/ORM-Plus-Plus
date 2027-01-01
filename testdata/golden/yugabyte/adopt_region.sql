INSERT INTO ormpp_leases (name, holder, fencing_token, expires_at)
		VALUES ($1, $2, 1, pg_catalog.to_char((pg_catalog.clock_timestamp() + interval '30 seconds') AT TIME ZONE 'utc', 'YYYY-MM-DD"T"HH24:MI:SS.US"000Z"')) ON CONFLICT (name) DO UPDATE SET
		holder = excluded.holder, expires_at = excluded.expires_at, fencing_token = ormpp_leases.fencing_token + 1;
-- args: "sperre:golden_order_events", "00000000-0000-7000-8000-00000000001d"

SELECT pg_catalog.clock_timestamp()::text;

SELECT p.prosrc FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
		WHERE n.nspname = pg_catalog.current_schema() AND p.proname = $1;
-- args: "ormpp_sperre_golden_order_events"

CREATE OR REPLACE FUNCTION "ormpp_sperre_golden_order_events"() RETURNS trigger AS $ormpp$BEGIN
  IF pg_catalog.current_setting('ormpp.builder', true) IS DISTINCT FROM 'on' AND (pg_catalog.transaction_timestamp() < '2001-02-03 04:05:06+00'::timestamptz + interval '1 second'
     OR EXISTS (SELECT 1 FROM ormpp_leases WHERE name = 'sperre:golden_order_events' AND expires_at > pg_catalog.to_char(pg_catalog.clock_timestamp() AT TIME ZONE 'utc', 'YYYY-MM-DD"T"HH24:MI:SS.US"000Z"'))) THEN
    RAISE EXCEPTION 'orm: % wird umgebaut, Schreibzugriff wiederholen', TG_TABLE_NAME USING ERRCODE = '40001';
  END IF;
  RETURN NULL;
END$ormpp$ LANGUAGE plpgsql;

SELECT COUNT(*) FROM pg_trigger t
		JOIN pg_class c ON c.oid = t.tgrelid JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = pg_catalog.current_schema() AND c.relname = $1 AND t.tgname = $2;
-- args: "golden_order_events", "ormpp_sperre_golden_order_events"

CREATE TRIGGER "ormpp_sperre_golden_order_events" BEFORE INSERT OR UPDATE OR DELETE ON "golden_order_events"
			FOR EACH STATEMENT EXECUTE FUNCTION "ormpp_sperre_golden_order_events"();

ALTER TABLE "golden_order_events" DROP CONSTRAINT IF EXISTS ormpp_barrier;

ALTER TABLE "golden_order_events" ADD CONSTRAINT ormpp_barrier CHECK (true) NOT VALID;

ALTER TABLE "golden_order_events" DROP CONSTRAINT IF EXISTS ormpp_barrier;

SET ormpp.builder = 'on';

CREATE TABLE "golden_order_events_geo_eu" (LIKE "golden_order_events" INCLUDING DEFAULTS INCLUDING CONSTRAINTS) WITH (COLOCATION = false) TABLESPACE "eu_space";

ALTER TABLE "golden_order_events_geo_eu" ADD CONSTRAINT "ck_golden_order_events_geo_eu_geo" CHECK ("geo" = 'eu');

WITH moved AS (DELETE FROM "golden_order_events_geo_default" WHERE "geo" = 'eu' RETURNING *) INSERT INTO "golden_order_events_geo_eu" SELECT * FROM moved;

UPDATE ormpp_leases SET expires_at = pg_catalog.to_char((pg_catalog.clock_timestamp() + interval '30 seconds') AT TIME ZONE 'utc', 'YYYY-MM-DD"T"HH24:MI:SS.US"000Z"')
		WHERE name = $1 AND holder = $2 AND expires_at > pg_catalog.to_char(pg_catalog.clock_timestamp() AT TIME ZONE 'utc', 'YYYY-MM-DD"T"HH24:MI:SS.US"000Z"');
-- args: "sperre:golden_order_events", "00000000-0000-7000-8000-00000000001d"

SET LOCAL default_tablespace = 'eu_space'; ALTER TABLE "golden_order_events" ATTACH PARTITION "golden_order_events_geo_eu" FOR VALUES IN ('eu');

ALTER TABLE "golden_order_events_geo_eu" DROP CONSTRAINT IF EXISTS "ck_golden_order_events_geo_eu_geo";

RESET ormpp.builder;

DROP TRIGGER IF EXISTS "ormpp_sperre_golden_order_events" ON "golden_order_events";

DELETE FROM ormpp_leases WHERE name = $1 AND holder = $2;
-- args: "sperre:golden_order_events", "00000000-0000-7000-8000-00000000001d"
