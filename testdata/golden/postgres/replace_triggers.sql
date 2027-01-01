SELECT c.relname, t.relname, x.indisunique, x.indisvalid AND x.indisready,
			EXISTS (SELECT 1 FROM pg_inherits h WHERE h.inhrelid = x.indexrelid),
			NOT EXISTS (SELECT 1 FROM pg_inherits h
				JOIN pg_class ci ON ci.oid = h.inhrelid
				JOIN pg_index cx ON cx.indexrelid = h.inhrelid
				JOIN pg_class ct ON ct.oid = cx.indrelid
				WHERE h.inhparent = x.indexrelid AND ci.reltablespace <> ct.reltablespace),
			-- indnullsnotdistinct kennt erst PostgreSQL 15, über JSON auch ältere Server.
			x.indpred IS NOT NULL OR COALESCE((pg_catalog.to_jsonb(x)->>'indnullsnotdistinct'::pg_catalog.text)::boolean, false),
			COALESCE(a.attname, '')
		FROM pg_index x
		JOIN pg_class c ON c.oid = x.indexrelid
		JOIN pg_class t ON t.oid = x.indrelid
		CROSS JOIN LATERAL pg_catalog.unnest(x.indkey::int2[]) WITH ORDINALITY AS k(attnum, ord)
		LEFT JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = k.attnum
		WHERE t.relnamespace = pg_catalog.current_schema()::pg_catalog.regnamespace::pg_catalog.oid AND k.ord <= x.indnkeyatts
		ORDER BY c.relname, k.ord;

SET LOCAL lock_timeout = '3s'; CREATE INDEX IF NOT EXISTS ormpp_dualwrite_failed ON ormpp_dualwrite_queue (tbl, pk) WHERE attempts > 0;

-- mit Tenant
SELECT p.prosrc FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
		WHERE n.nspname = pg_catalog.current_schema() AND p.proname = $1;
-- args: "ormpp_dw_golden_memo"

SET LOCAL lock_timeout = '3s'; CREATE OR REPLACE FUNCTION "ormpp_dw_golden_memo"() RETURNS trigger AS $ormpp$
BEGIN
  IF TG_OP = 'INSERT' THEN
    INSERT INTO ormpp_dualwrite_queue (tbl, pk, op, tenant_id, geo, changed_at)
    VALUES ('golden_memo', NEW."id", 'insert', NEW.tenant_id, NEW.geo, pg_catalog.to_char(pg_catalog.now() AT TIME ZONE 'utc', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'));
  ELSIF TG_OP = 'UPDATE' THEN
    INSERT INTO ormpp_dualwrite_queue (tbl, pk, op, tenant_id, geo, changed_at)
    VALUES ('golden_memo', NEW."id", 'update', OLD.tenant_id, OLD.geo, pg_catalog.to_char(pg_catalog.now() AT TIME ZONE 'utc', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'));
  ELSE
    INSERT INTO ormpp_dualwrite_queue (tbl, pk, op, tenant_id, geo, changed_at)
    VALUES ('golden_memo', OLD."id", 'delete', OLD.tenant_id, OLD.geo, pg_catalog.to_char(pg_catalog.now() AT TIME ZONE 'utc', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'));
  END IF;
  RETURN NULL;
END $ormpp$ LANGUAGE plpgsql;

SELECT COUNT(*) FROM pg_trigger t
		JOIN pg_class c ON c.oid = t.tgrelid JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = pg_catalog.current_schema() AND c.relname = $1 AND t.tgname = $2;
-- args: "golden_memo", "ormpp_dw_golden_memo_t"

SET LOCAL lock_timeout = '3s'; CREATE TRIGGER "ormpp_dw_golden_memo_t" AFTER INSERT OR UPDATE OR DELETE ON "golden_memo"
		FOR EACH ROW EXECUTE FUNCTION "ormpp_dw_golden_memo"();

-- ohne Tenant
SELECT p.prosrc FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
		WHERE n.nspname = pg_catalog.current_schema() AND p.proname = $1;
-- args: "ormpp_dw_golden_setting"

SET LOCAL lock_timeout = '3s'; CREATE OR REPLACE FUNCTION "ormpp_dw_golden_setting"() RETURNS trigger AS $ormpp$
BEGIN
  IF TG_OP = 'INSERT' THEN
    INSERT INTO ormpp_dualwrite_queue (tbl, pk, op, tenant_id, geo, changed_at)
    VALUES ('golden_setting', NEW."id", 'insert', '', NEW.geo, pg_catalog.to_char(pg_catalog.now() AT TIME ZONE 'utc', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'));
  ELSIF TG_OP = 'UPDATE' THEN
    INSERT INTO ormpp_dualwrite_queue (tbl, pk, op, tenant_id, geo, changed_at)
    VALUES ('golden_setting', NEW."id", 'update', '', OLD.geo, pg_catalog.to_char(pg_catalog.now() AT TIME ZONE 'utc', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'));
  ELSE
    INSERT INTO ormpp_dualwrite_queue (tbl, pk, op, tenant_id, geo, changed_at)
    VALUES ('golden_setting', OLD."id", 'delete', '', OLD.geo, pg_catalog.to_char(pg_catalog.now() AT TIME ZONE 'utc', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'));
  END IF;
  RETURN NULL;
END $ormpp$ LANGUAGE plpgsql;

SELECT COUNT(*) FROM pg_trigger t
		JOIN pg_class c ON c.oid = t.tgrelid JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = pg_catalog.current_schema() AND c.relname = $1 AND t.tgname = $2;
-- args: "golden_setting", "ormpp_dw_golden_setting_t"

SET LOCAL lock_timeout = '3s'; CREATE TRIGGER "ormpp_dw_golden_setting_t" AFTER INSERT OR UPDATE OR DELETE ON "golden_setting"
		FOR EACH ROW EXECUTE FUNCTION "ormpp_dw_golden_setting"();
