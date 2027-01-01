SELECT DISTINCT c.relname FROM pg_depend d
		JOIN pg_class c ON c.oid = d.objid AND c.relkind IN ('i', 'I')
		JOIN pg_attribute a ON a.attrelid = d.refobjid AND a.attnum = d.refobjsubid
		WHERE d.classid = 'pg_class'::pg_catalog.regclass::pg_catalog.oid
			AND d.refclassid = 'pg_class'::pg_catalog.regclass::pg_catalog.oid
			AND d.refobjid = pg_catalog.to_regclass(pg_catalog.format('%I', $1::text))::pg_catalog.oid AND a.attname = $2
			AND NOT EXISTS (SELECT 1 FROM pg_inherits h WHERE h.inhrelid = c.oid);
-- args: "golden_secret", "token"

SELECT udt_name FROM information_schema.columns
		WHERE table_name = $1 AND column_name = $2 AND table_schema = pg_catalog.current_schema();
-- args: "golden_secret", "token"

SET LOCAL lock_timeout = '3s'; ALTER TABLE "golden_secret" ALTER COLUMN "token" TYPE BYTEA USING convert_to("token", 'UTF8');

SELECT DISTINCT c.relname FROM pg_depend d
		JOIN pg_class c ON c.oid = d.objid AND c.relkind IN ('i', 'I')
		JOIN pg_attribute a ON a.attrelid = d.refobjid AND a.attnum = d.refobjsubid
		WHERE d.classid = 'pg_class'::pg_catalog.regclass::pg_catalog.oid
			AND d.refclassid = 'pg_class'::pg_catalog.regclass::pg_catalog.oid
			AND d.refobjid = pg_catalog.to_regclass(pg_catalog.format('%I', $1::text))::pg_catalog.oid AND a.attname = $2
			AND NOT EXISTS (SELECT 1 FROM pg_inherits h WHERE h.inhrelid = c.oid);
-- args: "golden_secret", "memo"

SELECT udt_name FROM information_schema.columns
		WHERE table_name = $1 AND column_name = $2 AND table_schema = pg_catalog.current_schema();
-- args: "golden_secret", "memo"

SET LOCAL lock_timeout = '3s'; ALTER TABLE "golden_secret" ALTER COLUMN "memo" TYPE BYTEA USING convert_to("memo", 'UTF8');

SELECT last_key, rows_done, state FROM ormpp_migration_progress WHERE version = $1 AND step = $2 AND geo = $3;
-- args: 2, "encrypt:GoldenSecret.Token+Memo", "local"

SELECT last_key, rows_done, state FROM ormpp_migration_progress WHERE version = $1 AND step = $2 AND geo = $3;
-- args: 2, "encrypt-open:golden_secret.token", "local"

SELECT last_key, rows_done, state FROM ormpp_migration_progress WHERE version = $1 AND step = $2 AND geo = $3;
-- args: 0, "encrypt-closed:golden_secret.token", "local"

SELECT last_key, rows_done, state FROM ormpp_migration_progress WHERE version = $1 AND step = $2 AND geo = $3;
-- args: 2, "encrypt-open:golden_secret.memo", "local"

SELECT last_key, rows_done, state FROM ormpp_migration_progress WHERE version = $1 AND step = $2 AND geo = $3;
-- args: 0, "encrypt-closed:golden_secret.memo", "local"

SELECT COALESCE(length("token"), 0) + COALESCE(length("memo"), 0) FROM "golden_secret" ORDER BY "id", geo LIMIT 10;

SELECT "id", "geo", "tenant_id", "token", "token_lookup", "memo" FROM "golden_secret" ORDER BY "id", geo LIMIT 1;

BEGIN;

UPDATE "golden_secret" SET "token" = $1, "token_lookup" = $2, "memo" = $3 WHERE "id" = $4 AND "geo" = $5 AND tenant_id = $6 AND "token" = $7 AND "memo" = $8;
-- args: <cipher v2, 39 Bytes>, x'0278bd115daf0684f331e0469d24c25e485cb72a3f6ba21b101ec52d7f895bc8d5', <cipher v2, 42 Bytes>, "00000000-0000-7000-8000-000000000006", "local", "00000000-0000-7000-8000-0000000000a1", "abc", "geheim"

INSERT INTO ormpp_migration_progress (version, step, geo, last_key, rows_done, state, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (version, step, geo) DO UPDATE SET
			last_key = excluded.last_key, rows_done = excluded.rows_done,
			state = excluded.state, updated_at = excluded.updated_at;
-- args: 2, "encrypt:GoldenSecret.Token+Memo", "local", "00000000-0000-7000-8000-000000000006", 1, "running", "<time>"

COMMIT;

SELECT COALESCE(length("token"), 0) + COALESCE(length("memo"), 0) FROM "golden_secret" WHERE "id" >= $1 AND ("id" > $2 OR geo > $3) ORDER BY "id", geo LIMIT 10;
-- args: "00000000-0000-7000-8000-000000000006", "00000000-0000-7000-8000-000000000006", "local"

SELECT "id", "geo", "tenant_id", "token", "token_lookup", "memo" FROM "golden_secret" WHERE "id" >= $1 AND ("id" > $2 OR geo > $3) ORDER BY "id", geo LIMIT 1;
-- args: "00000000-0000-7000-8000-000000000006", "00000000-0000-7000-8000-000000000006", "local"

SELECT instance_id, schema_version, last_heartbeat FROM ormpp_instances WHERE schema_version < $1;
-- args: 2

BEGIN;

DELETE FROM ormpp_migration_progress WHERE step = $1;
-- args: "encrypt-open:golden_secret.token"

INSERT INTO ormpp_migration_progress (version, step, geo, last_key, rows_done, state, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (version, step, geo) DO UPDATE SET
			last_key = excluded.last_key, rows_done = excluded.rows_done,
			state = excluded.state, updated_at = excluded.updated_at;
-- args: 0, "encrypt-closed:golden_secret.token", "local", base64 <cipher v2, 70 Bytes>, 0, "mark", "<time>"

DELETE FROM ormpp_migration_progress WHERE step = $1;
-- args: "encrypt-open:golden_secret.memo"

INSERT INTO ormpp_migration_progress (version, step, geo, last_key, rows_done, state, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (version, step, geo) DO UPDATE SET
			last_key = excluded.last_key, rows_done = excluded.rows_done,
			state = excluded.state, updated_at = excluded.updated_at;
-- args: 0, "encrypt-closed:golden_secret.memo", "local", base64 <cipher v2, 69 Bytes>, 0, "mark", "<time>"

INSERT INTO ormpp_migration_progress (version, step, geo, last_key, rows_done, state, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (version, step, geo) DO UPDATE SET
			last_key = excluded.last_key, rows_done = excluded.rows_done,
			state = excluded.state, updated_at = excluded.updated_at;
-- args: 2, "encrypt:GoldenSecret.Token+Memo", "local", "00000000-0000-7000-8000-000000000006", 1, "done", "<time>"

COMMIT;

SELECT DISTINCT c.relname FROM pg_depend d
		JOIN pg_class c ON c.oid = d.objid AND c.relkind IN ('i', 'I')
		JOIN pg_attribute a ON a.attrelid = d.refobjid AND a.attnum = d.refobjsubid
		WHERE d.classid = 'pg_class'::pg_catalog.regclass::pg_catalog.oid
			AND d.refclassid = 'pg_class'::pg_catalog.regclass::pg_catalog.oid
			AND d.refobjid = pg_catalog.to_regclass(pg_catalog.format('%I', $1::text))::pg_catalog.oid AND a.attname = $2
			AND NOT EXISTS (SELECT 1 FROM pg_inherits h WHERE h.inhrelid = c.oid);
-- args: "golden_secret", "token"

SELECT DISTINCT c.relname FROM pg_depend d
		JOIN pg_class c ON c.oid = d.objid AND c.relkind IN ('i', 'I')
		JOIN pg_attribute a ON a.attrelid = d.refobjid AND a.attnum = d.refobjsubid
		WHERE d.classid = 'pg_class'::pg_catalog.regclass::pg_catalog.oid
			AND d.refclassid = 'pg_class'::pg_catalog.regclass::pg_catalog.oid
			AND d.refobjid = pg_catalog.to_regclass(pg_catalog.format('%I', $1::text))::pg_catalog.oid AND a.attname = $2
			AND NOT EXISTS (SELECT 1 FROM pg_inherits h WHERE h.inhrelid = c.oid);
-- args: "golden_secret", "memo"
