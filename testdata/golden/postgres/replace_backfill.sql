SELECT last_key, rows_done, state FROM ormpp_migration_progress WHERE version = $1 AND step = $2 AND geo = $3;
-- args: 2, "replace:GoldenMemoV1->GoldenNote", "local"

INSERT INTO ormpp_migration_progress (version, step, geo, last_key, rows_done, state, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (version, step, geo) DO UPDATE SET
			last_key = excluded.last_key, rows_done = excluded.rows_done,
			state = excluded.state, updated_at = excluded.updated_at;
-- args: 2, "origins:replace:GoldenMemoV1->GoldenNote", "local", "", 0, "done", "<time>"

SELECT last_key, rows_done, state FROM ormpp_migration_progress WHERE version = $1 AND step = $2 AND geo = $3;
-- args: 2, "origins:replace:GoldenMemoV1->GoldenNote", "local"

SELECT "id" FROM "golden_memo" ORDER BY "id" DESC LIMIT 1;

SELECT "id", "name", "body", "tenant_id", "geo" FROM "golden_memo"  WHERE "id" <= $1 ORDER BY "id", geo LIMIT 10;
-- args: "00000000-0000-7000-8000-000000000002"

BEGIN;

SELECT tenant_id, old_id, new_id, old_state, mac FROM ormpp_dualwrite_ids
			WHERE tbl = $1 AND old_id IN ($2);
-- args: "golden_memo", "00000000-0000-7000-8000-000000000001"

SELECT tenant_id, "id" FROM "golden_note" WHERE "id" IN ($1);
-- args: "00000000-0000-7000-8000-000000000001"

INSERT INTO "golden_note" ("id", "title", "body", "tenant_id", "geo") VALUES ($1, $2, $3, $4, $5) ON CONFLICT ("id") DO UPDATE SET "title" = excluded."title", "body" = excluded."body", "tenant_id" = excluded."tenant_id", "geo" = excluded."geo" WHERE "golden_note".tenant_id = excluded.tenant_id;
-- args: "00000000-0000-7000-8000-000000000001", "Titel", "Text", "00000000-0000-7000-8000-0000000000a1", "local"

INSERT INTO ormpp_dualwrite_ids (tbl, tenant_id, old_id, new_id, old_state, mac)
		VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT (tbl, tenant_id, old_id) DO UPDATE SET
		new_id = excluded.new_id, old_state = excluded.old_state, mac = excluded.mac;
-- args: "golden_memo", "00000000-0000-7000-8000-0000000000a1", "00000000-0000-7000-8000-000000000001", "00000000-0000-7000-8000-000000000001", "96426dd9c15a6b634714bd6d255af41bee43c408e5d7f5617de13b7c10c16cf0", "737461746963:3601e4a96763f2f4dd82757be07b431c75e08664f002c683f284be8de9df89da"

INSERT INTO ormpp_migration_progress (version, step, geo, last_key, rows_done, state, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (version, step, geo) DO UPDATE SET
			last_key = excluded.last_key, rows_done = excluded.rows_done,
			state = excluded.state, updated_at = excluded.updated_at;
-- args: 2, "replace:GoldenMemoV1->GoldenNote", "local", "00000000-0000-7000-8000-000000000001", 1, "running", "<time>"

COMMIT;

SELECT "id", "name", "body", "tenant_id", "geo" FROM "golden_memo"  WHERE "id" <= $1 AND "id" >= $2 AND ("id" > $3 OR geo > $4) ORDER BY "id", geo LIMIT 10;
-- args: "00000000-0000-7000-8000-000000000002", "00000000-0000-7000-8000-000000000001", "00000000-0000-7000-8000-000000000001", "local"

INSERT INTO ormpp_migration_progress (version, step, geo, last_key, rows_done, state, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (version, step, geo) DO UPDATE SET
			last_key = excluded.last_key, rows_done = excluded.rows_done,
			state = excluded.state, updated_at = excluded.updated_at;
-- args: 2, "replace:GoldenMemoV1->GoldenNote", "local", "00000000-0000-7000-8000-000000000001", 1, "done", "<time>"
