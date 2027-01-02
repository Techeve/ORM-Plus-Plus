SELECT cl.relname, c.conname
		FROM pg_constraint c
		JOIN pg_class cl ON cl.oid = c.conrelid
		JOIN pg_class tg ON tg.oid = c.confrelid
		WHERE c.contype = 'f' AND tg.relname = $1
		  AND tg.relnamespace = pg_catalog.current_schema()::pg_catalog.regnamespace::pg_catalog.oid
		  AND cl.relname <> tg.relname;
-- args: "golden_project"

INSERT INTO ormpp_leases (name, holder, fencing_token, expires_at)
		VALUES ($1, $2, 1, pg_catalog.to_char((pg_catalog.clock_timestamp() + interval '30 seconds') AT TIME ZONE 'utc', 'YYYY-MM-DD"T"HH24:MI:SS.US"000Z"')) ON CONFLICT (name) DO UPDATE SET
		holder = excluded.holder, expires_at = excluded.expires_at, fencing_token = ormpp_leases.fencing_token + 1;
-- args: "sperre:golden_project", "00000000-0000-7000-8000-00000000001d"

SELECT pg_catalog.clock_timestamp()::text;

SELECT p.prosrc FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
		WHERE n.nspname = pg_catalog.current_schema() AND p.proname = $1;
-- args: "ormpp_sperre_golden_project"

CREATE OR REPLACE FUNCTION "ormpp_sperre_golden_project"() RETURNS trigger AS $ormpp$BEGIN
  IF pg_catalog.current_setting('ormpp.builder', true) IS DISTINCT FROM 'on' AND (pg_catalog.transaction_timestamp() < '2001-02-03 04:05:06+00'::timestamptz + interval '1 second'
     OR EXISTS (SELECT 1 FROM ormpp_leases WHERE name = 'sperre:golden_project' AND expires_at > pg_catalog.to_char(pg_catalog.clock_timestamp() AT TIME ZONE 'utc', 'YYYY-MM-DD"T"HH24:MI:SS.US"000Z"'))) THEN
    RAISE EXCEPTION 'orm: % wird umgebaut, Schreibzugriff wiederholen', TG_TABLE_NAME USING ERRCODE = '40001';
  END IF;
  RETURN NULL;
END$ormpp$ LANGUAGE plpgsql;

SELECT COUNT(*) FROM pg_trigger t
		JOIN pg_class c ON c.oid = t.tgrelid JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = pg_catalog.current_schema() AND c.relname = $1 AND t.tgname = $2;
-- args: "golden_project", "ormpp_sperre_golden_project"

CREATE TRIGGER "ormpp_sperre_golden_project" BEFORE INSERT OR UPDATE OR DELETE ON "golden_project"
			FOR EACH STATEMENT EXECUTE FUNCTION "ormpp_sperre_golden_project"();

ALTER TABLE "golden_project" DROP CONSTRAINT IF EXISTS ormpp_barrier;

ALTER TABLE "golden_project" ADD CONSTRAINT ormpp_barrier CHECK (true) NOT VALID;

ALTER TABLE "golden_project" DROP CONSTRAINT IF EXISTS ormpp_barrier;

SET ormpp.builder = 'on';

SELECT relkind FROM pg_class
		WHERE relname = $1 AND relnamespace = pg_catalog.current_schema()::pg_catalog.regnamespace::pg_catalog.oid
		  AND relkind IN ('r', 'p');
-- args: "golden_project"

DROP TABLE IF EXISTS "golden_project_ormppneu" CASCADE;

CREATE TABLE "golden_project_ormppneu" (
  "id" TEXT NOT NULL,
  "title" TEXT NOT NULL,
  "status" TEXT NOT NULL DEFAULT 'draft' CHECK ("status" IN ('draft', 'published')),
  "owner" TEXT NOT NULL,
  "reviewer" TEXT,
  "labels" JSONB NOT NULL,
  "note" TEXT,
  "count" BIGINT NOT NULL DEFAULT '1',
  "score" DOUBLE PRECISION NOT NULL,
  "active" BIGINT NOT NULL,
  "payload" BYTEA NOT NULL,
  "version" BIGINT NOT NULL,
  "created_at" TEXT NOT NULL,
  "updated_at" TEXT NOT NULL,
  tenant_id TEXT NOT NULL,
  geo TEXT NOT NULL DEFAULT 'local',
  PRIMARY KEY ("id", "geo")
) PARTITION BY LIST ("geo");

CREATE UNIQUE INDEX "ux_golden_project_owner_title_ormppneu" ON "golden_project_ormppneu" ("tenant_id", "owner", "title", "geo");

CREATE INDEX "ix_golden_project_owner_ormppneu" ON "golden_project_ormppneu" ("owner");

CREATE INDEX "ix_golden_project_reviewer_ormppneu" ON "golden_project_ormppneu" ("reviewer");

CREATE INDEX "ix_golden_project_status_created_at_ormppneu" ON "golden_project_ormppneu" ("tenant_id", "status", "created_at");

CREATE TABLE IF NOT EXISTS "golden_project_geo_default" PARTITION OF "golden_project_ormppneu" DEFAULT;

SET LOCAL default_tablespace = 'eu_space'; CREATE TABLE IF NOT EXISTS "golden_project_geo_eu" PARTITION OF "golden_project_ormppneu" FOR VALUES IN ('eu') WITH (COLOCATION = false) TABLESPACE "eu_space";

SET LOCAL default_tablespace = 'us_space'; CREATE TABLE IF NOT EXISTS "golden_project_geo_us" PARTITION OF "golden_project_ormppneu" FOR VALUES IN ('us') WITH (COLOCATION = false) TABLESPACE "us_space";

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

SELECT a.attname, a.attnotnull, COALESCE(c.conname, ''), COALESCE(pg_catalog.pg_get_constraintdef(c.oid), '')
		FROM pg_class t
		JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum > 0 AND NOT a.attisdropped
		LEFT JOIN pg_constraint c ON c.conrelid = t.oid AND c.contype = 'c' AND c.conkey = ARRAY[a.attnum]
		WHERE t.relname = $1 AND t.relnamespace = pg_catalog.current_schema()::pg_catalog.regnamespace::pg_catalog.oid
		ORDER BY a.attnum, c.conname;
-- args: "golden_project"

SELECT a.attname, a.attnotnull, COALESCE(c.conname, ''), COALESCE(pg_catalog.pg_get_constraintdef(c.oid), '')
		FROM pg_class t
		JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum > 0 AND NOT a.attisdropped
		LEFT JOIN pg_constraint c ON c.conrelid = t.oid AND c.contype = 'c' AND c.conkey = ARRAY[a.attnum]
		WHERE t.relname = $1 AND t.relnamespace = pg_catalog.current_schema()::pg_catalog.regnamespace::pg_catalog.oid
		ORDER BY a.attnum, c.conname;
-- args: "golden_project_ormppneu"

SELECT column_name FROM information_schema.columns
		 WHERE table_name = $1 AND table_schema = pg_catalog.current_schema();
-- args: "golden_project"

SELECT column_name FROM information_schema.columns
		 WHERE table_name = $1 AND table_schema = pg_catalog.current_schema();
-- args: "golden_project_ormppneu"

SELECT "id" FROM (SELECT "id" FROM "golden_project" WHERE "id" > $1 ORDER BY "id" LIMIT 5000) k ORDER BY "id" DESC LIMIT 1;
-- args: ""

INSERT INTO "golden_project_ormppneu" ("id", "title", "geo") SELECT "id", "title", "geo" FROM "golden_project" WHERE "id" > $1 AND "id" <= $2;
-- args: "", "00000000-0000-7000-8000-000000000009"

SELECT "id" FROM (SELECT "id" FROM "golden_project" WHERE "id" > $1 ORDER BY "id" LIMIT 5000) k ORDER BY "id" DESC LIMIT 1;
-- args: "00000000-0000-7000-8000-000000000009"

SELECT (SELECT COUNT(*) FROM "golden_project"), (SELECT COUNT(*) FROM "golden_project_ormppneu");

SELECT relkind FROM pg_class
		WHERE relname = $1 AND relnamespace = pg_catalog.current_schema()::pg_catalog.regnamespace::pg_catalog.oid
		  AND relkind IN ('r', 'p');
-- args: "golden_project"

SELECT cl.relname, a.attname, tg.relname,
			CASE c.confdeltype WHEN 'c' THEN 'CASCADE' WHEN 'n' THEN 'SET NULL' ELSE 'RESTRICT' END
		FROM pg_constraint c
		JOIN pg_class cl ON cl.oid = c.conrelid
		JOIN pg_class tg ON tg.oid = c.confrelid
		JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = c.conkey[1]
		WHERE c.contype = 'f' AND pg_catalog.array_length(c.conkey, 1) = 1
		  AND cl.relnamespace = pg_catalog.current_schema()::pg_catalog.regnamespace::pg_catalog.oid
		  AND tg.relnamespace = cl.relnamespace;

ALTER TABLE "golden_project_ormppneu" ADD CONSTRAINT "golden_project_tenant_id_fkey" FOREIGN KEY ("tenant_id") REFERENCES ormpp_tenants (tenant_id);

SELECT COUNT(*) FROM pg_trigger t
		JOIN pg_class c ON c.oid = t.tgrelid JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = pg_catalog.current_schema() AND c.relname = $1 AND t.tgname = $2;
-- args: "golden_project", "ormpp_dw_golden_project_t"

UPDATE ormpp_leases SET expires_at = pg_catalog.to_char((pg_catalog.clock_timestamp() + interval '30 seconds') AT TIME ZONE 'utc', 'YYYY-MM-DD"T"HH24:MI:SS.US"000Z"')
		WHERE name = $1 AND holder = $2 AND expires_at > pg_catalog.to_char(pg_catalog.clock_timestamp() AT TIME ZONE 'utc', 'YYYY-MM-DD"T"HH24:MI:SS.US"000Z"');
-- args: "sperre:golden_project", "00000000-0000-7000-8000-00000000001d"

SELECT cl.relname, c.conname
		FROM pg_constraint c
		JOIN pg_class cl ON cl.oid = c.conrelid
		JOIN pg_class tg ON tg.oid = c.confrelid
		WHERE c.contype = 'f' AND tg.relname = $1
		  AND tg.relnamespace = pg_catalog.current_schema()::pg_catalog.regnamespace::pg_catalog.oid
		  AND cl.relname <> tg.relname;
-- args: "golden_project"

ALTER TABLE "golden_task" DROP CONSTRAINT IF EXISTS "golden_task_project_fkey";

SELECT indexname FROM pg_indexes WHERE tablename = $1 AND schemaname = pg_catalog.current_schema();
-- args: "golden_project"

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

ALTER INDEX IF EXISTS "golden_project_pkey" RENAME TO "golden_project_pkey_ormppweg";

ALTER TABLE "golden_project" RENAME TO "golden_project_ormppweg";

SELECT relkind FROM pg_class
		WHERE relname = $1 AND relnamespace = pg_catalog.current_schema()::pg_catalog.regnamespace::pg_catalog.oid
		  AND relkind IN ('r', 'p');
-- args: "golden_project_ormppneu"

ALTER TABLE "golden_project_ormppneu" RENAME TO "golden_project";

SELECT indexname FROM pg_indexes WHERE tablename = $1 AND schemaname = pg_catalog.current_schema();
-- args: "golden_project_ormppweg"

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

ALTER INDEX IF EXISTS "golden_project_pkey" RENAME TO "golden_project_pkey_ormppweg";

ALTER INDEX IF EXISTS "golden_project_ormppneu_pkey" RENAME TO "golden_project_pkey";

ALTER INDEX IF EXISTS "ux_golden_project_owner_title_ormppneu" RENAME TO "ux_golden_project_owner_title";

ALTER INDEX IF EXISTS "ix_golden_project_owner_ormppneu" RENAME TO "ix_golden_project_owner";

ALTER INDEX IF EXISTS "ix_golden_project_reviewer_ormppneu" RENAME TO "ix_golden_project_reviewer";

ALTER INDEX IF EXISTS "ix_golden_project_status_created_at_ormppneu" RENAME TO "ix_golden_project_status_created_at";

RESET ormpp.builder;

DROP TRIGGER IF EXISTS "ormpp_sperre_golden_project" ON "golden_project";

DELETE FROM ormpp_leases WHERE name = $1 AND holder = $2;
-- args: "sperre:golden_project", "00000000-0000-7000-8000-00000000001d"

DROP TABLE IF EXISTS "golden_project_ormppweg";
