SELECT DISTINCT m.name FROM sqlite_master m JOIN pragma_index_xinfo(m.name) x
		WHERE m.type = 'index' AND m.sql IS NOT NULL AND m.tbl_name = ? AND x."key" = 1 AND x.name = ?;
-- args: "golden_secret", "token"

SELECT DISTINCT m.name FROM sqlite_master m JOIN pragma_index_xinfo(m.name) x
		WHERE m.type = 'index' AND m.sql IS NOT NULL AND m.tbl_name = ? AND x."key" = 1 AND x.name = ?;
-- args: "golden_secret", "memo"

SELECT last_key, rows_done, state FROM ormpp_migration_progress WHERE version = ? AND step = ? AND geo = ?;
-- args: 2, "encrypt:GoldenSecret.Token+Memo", "local"

SELECT last_key, rows_done, state FROM ormpp_migration_progress WHERE version = ? AND step = ? AND geo = ?;
-- args: 2, "encrypt-open:golden_secret.token", "local"

SELECT last_key, rows_done, state FROM ormpp_migration_progress WHERE version = ? AND step = ? AND geo = ?;
-- args: 0, "encrypt-closed:golden_secret.token", "local"

SELECT last_key, rows_done, state FROM ormpp_migration_progress WHERE version = ? AND step = ? AND geo = ?;
-- args: 2, "encrypt-open:golden_secret.memo", "local"

SELECT last_key, rows_done, state FROM ormpp_migration_progress WHERE version = ? AND step = ? AND geo = ?;
-- args: 0, "encrypt-closed:golden_secret.memo", "local"

SELECT COALESCE(length("token"), 0) + COALESCE(length("memo"), 0) FROM "golden_secret" ORDER BY "id", geo LIMIT 10;

SELECT "id", "geo", "tenant_id", "token", "token_lookup", "memo" FROM "golden_secret" ORDER BY "id", geo LIMIT 1;

BEGIN;

UPDATE "golden_secret" SET "token" = ?, "token_lookup" = ?, "memo" = ? WHERE "id" = ? AND "geo" = ? AND tenant_id = ? AND "token" = ? AND "memo" = ?;
-- args: <cipher v2, 39 Bytes>, x'0278bd115daf0684f331e0469d24c25e485cb72a3f6ba21b101ec52d7f895bc8d5', <cipher v2, 42 Bytes>, "00000000-0000-7000-8000-000000000006", "local", "00000000-0000-7000-8000-0000000000a1", "abc", "geheim"

INSERT INTO ormpp_migration_progress (version, step, geo, last_key, rows_done, state, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT (version, step, geo) DO UPDATE SET
			last_key = excluded.last_key, rows_done = excluded.rows_done,
			state = excluded.state, updated_at = excluded.updated_at;
-- args: 2, "encrypt:GoldenSecret.Token+Memo", "local", "00000000-0000-7000-8000-000000000006", 1, "running", "<time>"

COMMIT;

SELECT COALESCE(length("token"), 0) + COALESCE(length("memo"), 0) FROM "golden_secret" WHERE "id" >= ? AND ("id" > ? OR geo > ?) ORDER BY "id", geo LIMIT 10;
-- args: "00000000-0000-7000-8000-000000000006", "00000000-0000-7000-8000-000000000006", "local"

SELECT "id", "geo", "tenant_id", "token", "token_lookup", "memo" FROM "golden_secret" WHERE "id" >= ? AND ("id" > ? OR geo > ?) ORDER BY "id", geo LIMIT 1;
-- args: "00000000-0000-7000-8000-000000000006", "00000000-0000-7000-8000-000000000006", "local"

VACUUM;

PRAGMA wal_checkpoint(TRUNCATE);

SELECT instance_id, schema_version, last_heartbeat FROM ormpp_instances WHERE schema_version < ?;
-- args: 2

BEGIN;

DELETE FROM ormpp_migration_progress WHERE step = ?;
-- args: "encrypt-open:golden_secret.token"

INSERT INTO ormpp_migration_progress (version, step, geo, last_key, rows_done, state, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT (version, step, geo) DO UPDATE SET
			last_key = excluded.last_key, rows_done = excluded.rows_done,
			state = excluded.state, updated_at = excluded.updated_at;
-- args: 0, "encrypt-closed:golden_secret.token", "local", base64 <cipher v2, 70 Bytes>, 0, "mark", "<time>"

DELETE FROM ormpp_migration_progress WHERE step = ?;
-- args: "encrypt-open:golden_secret.memo"

INSERT INTO ormpp_migration_progress (version, step, geo, last_key, rows_done, state, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT (version, step, geo) DO UPDATE SET
			last_key = excluded.last_key, rows_done = excluded.rows_done,
			state = excluded.state, updated_at = excluded.updated_at;
-- args: 0, "encrypt-closed:golden_secret.memo", "local", base64 <cipher v2, 69 Bytes>, 0, "mark", "<time>"

INSERT INTO ormpp_migration_progress (version, step, geo, last_key, rows_done, state, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT (version, step, geo) DO UPDATE SET
			last_key = excluded.last_key, rows_done = excluded.rows_done,
			state = excluded.state, updated_at = excluded.updated_at;
-- args: 2, "encrypt:GoldenSecret.Token+Memo", "local", "00000000-0000-7000-8000-000000000006", 1, "done", "<time>"

COMMIT;

SELECT DISTINCT m.name FROM sqlite_master m JOIN pragma_index_xinfo(m.name) x
		WHERE m.type = 'index' AND m.sql IS NOT NULL AND m.tbl_name = ? AND x."key" = 1 AND x.name = ?;
-- args: "golden_secret", "token"

SELECT DISTINCT m.name FROM sqlite_master m JOIN pragma_index_xinfo(m.name) x
		WHERE m.type = 'index' AND m.sql IS NOT NULL AND m.tbl_name = ? AND x."key" = 1 AND x.name = ?;
-- args: "golden_secret", "memo"
