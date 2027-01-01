SELECT a.attname, a.attnotnull, COALESCE(c.conname, ''), COALESCE(pg_catalog.pg_get_constraintdef(c.oid), '')
		FROM pg_class t
		JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum > 0 AND NOT a.attisdropped
		LEFT JOIN pg_constraint c ON c.conrelid = t.oid AND c.contype = 'c' AND c.conkey = ARRAY[a.attnum]
		WHERE t.relname = $1 AND t.relnamespace = pg_catalog.current_schema()::pg_catalog.regnamespace::pg_catalog.oid
		ORDER BY a.attnum, c.conname;
-- args: "golden_project"

ALTER TABLE "golden_project" ALTER COLUMN "note" DROP NOT NULL;

ALTER TABLE "golden_project" ADD CHECK ("status" IN ('draft', 'published'));

ALTER TABLE "golden_project" DROP CONSTRAINT IF EXISTS "golden_project_status_check";
