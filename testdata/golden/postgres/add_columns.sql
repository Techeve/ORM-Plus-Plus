SELECT column_name FROM information_schema.columns
		 WHERE table_name = $1 AND table_schema = pg_catalog.current_schema();
-- args: "golden_user"

SET LOCAL lock_timeout = '3s'; ALTER TABLE "golden_user" ADD COLUMN "email" TEXT NOT NULL DEFAULT '';

SET LOCAL lock_timeout = '3s'; ALTER TABLE "golden_user" ADD COLUMN "name" TEXT NOT NULL DEFAULT '';

SELECT column_name FROM information_schema.columns
		 WHERE table_name = $1 AND table_schema = pg_catalog.current_schema();
-- args: "golden_project"

SET LOCAL lock_timeout = '3s'; ALTER TABLE "golden_project" ADD COLUMN "title" TEXT NOT NULL DEFAULT '';

SET LOCAL lock_timeout = '3s'; ALTER TABLE "golden_project" ADD COLUMN "status" TEXT NOT NULL DEFAULT 'draft' CHECK ("status" IN ('draft', 'published'));

SET LOCAL lock_timeout = '3s'; ALTER TABLE "golden_project" ADD COLUMN "owner" TEXT NOT NULL DEFAULT '00000000-0000-0000-0000-000000000000';

SET LOCAL lock_timeout = '3s'; ALTER TABLE "golden_project" ADD COLUMN "reviewer" TEXT;

SET LOCAL lock_timeout = '3s'; ALTER TABLE "golden_project" ADD COLUMN "labels" JSONB NOT NULL DEFAULT 'null';

SET LOCAL lock_timeout = '3s'; ALTER TABLE "golden_project" ADD COLUMN "note" TEXT;

SET LOCAL lock_timeout = '3s'; ALTER TABLE "golden_project" ADD COLUMN "count" BIGINT NOT NULL DEFAULT '1';

SET LOCAL lock_timeout = '3s'; ALTER TABLE "golden_project" ADD COLUMN "score" DOUBLE PRECISION NOT NULL DEFAULT 0;

SET LOCAL lock_timeout = '3s'; ALTER TABLE "golden_project" ADD COLUMN "active" BIGINT NOT NULL DEFAULT 0;

SET LOCAL lock_timeout = '3s'; ALTER TABLE "golden_project" ADD COLUMN "payload" BYTEA NOT NULL DEFAULT '\x';

SET LOCAL lock_timeout = '3s'; ALTER TABLE "golden_project" ADD COLUMN "version" BIGINT NOT NULL DEFAULT 0;

SET LOCAL lock_timeout = '3s'; ALTER TABLE "golden_project" ADD COLUMN "created_at" TEXT NOT NULL DEFAULT '0001-01-01T00:00:00.000000000Z';

SET LOCAL lock_timeout = '3s'; ALTER TABLE "golden_project" ADD COLUMN "updated_at" TEXT NOT NULL DEFAULT '0001-01-01T00:00:00.000000000Z';

SELECT column_name FROM information_schema.columns
		 WHERE table_name = $1 AND table_schema = pg_catalog.current_schema();
-- args: "golden_secret"

DELETE FROM ormpp_migration_progress WHERE version = 0 AND step = $1;
-- args: "filled-only:golden_secret.token"

DELETE FROM ormpp_migration_progress WHERE version = 0 AND step = $1;
-- args: "fill-empty:golden_secret"

SET LOCAL lock_timeout = '3s'; ALTER TABLE "golden_secret" ADD COLUMN "token" BYTEA NOT NULL DEFAULT '\x';

DELETE FROM ormpp_migration_progress WHERE version = 0 AND step = $1;
-- args: "filled-only:golden_secret.memo"

DELETE FROM ormpp_migration_progress WHERE version = 0 AND step = $1;
-- args: "fill-empty:golden_secret"

SET LOCAL lock_timeout = '3s'; ALTER TABLE "golden_secret" ADD COLUMN "memo" BYTEA NOT NULL DEFAULT '\x';

DELETE FROM ormpp_migration_progress WHERE version = 0 AND step = $1;
-- args: "lookup-fill:golden_secret"

SET LOCAL lock_timeout = '3s'; ALTER TABLE "golden_secret" ADD COLUMN "token_lookup" BYTEA;

SELECT column_name FROM information_schema.columns
		 WHERE table_name = $1 AND table_schema = pg_catalog.current_schema();
-- args: "golden_ledger"

SET LOCAL lock_timeout = '3s'; ALTER TABLE "golden_ledger" ADD COLUMN "label" TEXT NOT NULL DEFAULT '';

SET LOCAL lock_timeout = '3s'; ALTER TABLE "golden_ledger" ADD COLUMN "amount" BIGINT NOT NULL DEFAULT 0;

SET LOCAL lock_timeout = '3s'; ALTER TABLE "golden_ledger" ADD COLUMN "rate" DOUBLE PRECISION NOT NULL DEFAULT 0;

SET LOCAL lock_timeout = '3s'; ALTER TABLE "golden_ledger" ADD COLUMN "open" BIGINT NOT NULL DEFAULT 0;

SET LOCAL lock_timeout = '3s'; ALTER TABLE "golden_ledger" ADD COLUMN "booked" TEXT NOT NULL DEFAULT '0001-01-01T00:00:00.000000000Z';

SET LOCAL lock_timeout = '3s'; ALTER TABLE "golden_ledger" ADD COLUMN "raw" BYTEA NOT NULL DEFAULT '\x';

SET LOCAL lock_timeout = '3s'; ALTER TABLE "golden_ledger" ADD COLUMN "tags" JSONB NOT NULL DEFAULT 'null';

SET LOCAL lock_timeout = '3s'; ALTER TABLE "golden_ledger" ADD COLUMN "parent" TEXT;

SET LOCAL lock_timeout = '3s'; ALTER TABLE "golden_ledger" ADD COLUMN "row_mac" BYTEA;

SELECT column_name FROM information_schema.columns
		 WHERE table_name = $1 AND table_schema = pg_catalog.current_schema();
-- args: "golden_setting"

SET LOCAL lock_timeout = '3s'; ALTER TABLE "golden_setting" ADD COLUMN "name" TEXT NOT NULL DEFAULT '';

SET LOCAL lock_timeout = '3s'; ALTER TABLE "golden_setting" ADD COLUMN "value" TEXT NOT NULL DEFAULT '';

SELECT column_name FROM information_schema.columns
		 WHERE table_name = $1 AND table_schema = pg_catalog.current_schema();
-- args: "golden_place"

SET LOCAL lock_timeout = '3s'; ALTER TABLE "golden_place" ADD COLUMN "name" TEXT NOT NULL DEFAULT '';

SET LOCAL lock_timeout = '3s'; ALTER TABLE "golden_place" ADD COLUMN geo_replicas TEXT NOT NULL DEFAULT '[]';

SELECT schema_version, target_version, phase, models_checksum FROM ormpp_schema_state WHERE id = 1;

SELECT a.attname, a.attnotnull, COALESCE(c.conname, ''), COALESCE(pg_catalog.pg_get_constraintdef(c.oid), '')
		FROM pg_class t
		JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum > 0 AND NOT a.attisdropped
		LEFT JOIN pg_constraint c ON c.conrelid = t.oid AND c.contype = 'c' AND c.conkey = ARRAY[a.attnum]
		WHERE t.relname = $1 AND t.relnamespace = pg_catalog.current_schema()::pg_catalog.regnamespace::pg_catalog.oid
		ORDER BY a.attnum, c.conname;
-- args: "golden_user"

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
-- args: "golden_secret"

SELECT a.attname, a.attnotnull, COALESCE(c.conname, ''), COALESCE(pg_catalog.pg_get_constraintdef(c.oid), '')
		FROM pg_class t
		JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum > 0 AND NOT a.attisdropped
		LEFT JOIN pg_constraint c ON c.conrelid = t.oid AND c.contype = 'c' AND c.conkey = ARRAY[a.attnum]
		WHERE t.relname = $1 AND t.relnamespace = pg_catalog.current_schema()::pg_catalog.regnamespace::pg_catalog.oid
		ORDER BY a.attnum, c.conname;
-- args: "golden_ledger"

SELECT a.attname, a.attnotnull, COALESCE(c.conname, ''), COALESCE(pg_catalog.pg_get_constraintdef(c.oid), '')
		FROM pg_class t
		JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum > 0 AND NOT a.attisdropped
		LEFT JOIN pg_constraint c ON c.conrelid = t.oid AND c.contype = 'c' AND c.conkey = ARRAY[a.attnum]
		WHERE t.relname = $1 AND t.relnamespace = pg_catalog.current_schema()::pg_catalog.regnamespace::pg_catalog.oid
		ORDER BY a.attnum, c.conname;
-- args: "golden_setting"

SELECT a.attname, a.attnotnull, COALESCE(c.conname, ''), COALESCE(pg_catalog.pg_get_constraintdef(c.oid), '')
		FROM pg_class t
		JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum > 0 AND NOT a.attisdropped
		LEFT JOIN pg_constraint c ON c.conrelid = t.oid AND c.contype = 'c' AND c.conkey = ARRAY[a.attnum]
		WHERE t.relname = $1 AND t.relnamespace = pg_catalog.current_schema()::pg_catalog.regnamespace::pg_catalog.oid
		ORDER BY a.attnum, c.conname;
-- args: "golden_place"
