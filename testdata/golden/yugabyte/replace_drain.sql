SELECT last_key, rows_done, state FROM ormpp_migration_progress WHERE version = $1 AND step = $2 AND geo = $3;
-- args: 2, "replace:GoldenMemoV1->GoldenNote", "local"

SELECT last_key, rows_done, state FROM ormpp_migration_progress WHERE version = $1 AND step = $2 AND geo = $3;
-- args: 2, "origins:replace:GoldenMemoV1->GoldenNote", "local"

SELECT q.id, q.tbl, q.pk, q.op, q.tenant_id, q.geo, q.attempts FROM ormpp_dualwrite_queue q
		WHERE q.tbl IN ($1) AND q.id > $2 AND NOT EXISTS (SELECT 1 FROM ormpp_dualwrite_queue f
	WHERE f.attempts > 0 AND f.tbl = q.tbl AND f.pk = q.pk AND f.id <= q.id
	AND (f.tenant_id = q.tenant_id OR f.tenant_id = '' OR q.tenant_id = '') AND f.retry_at > $3)
		ORDER BY q.id LIMIT 200;
-- args: "golden_memo", 0, "<time>"

BEGIN;

DELETE FROM ormpp_dualwrite_queue
		WHERE id = $1 AND tbl = $2 AND pk = $3 AND tenant_id = $4 AND geo = $5 RETURNING op;
-- args: 1, "golden_memo", "00000000-0000-7000-8000-000000000001", "00000000-0000-7000-8000-0000000000a1", "local"

SELECT "id", "name", "body", "tenant_id", "geo" FROM "golden_memo" WHERE "id" = $1 AND tenant_id = $2 AND "geo" = $3 ORDER BY "id", geo LIMIT 500 FOR UPDATE;
-- args: "00000000-0000-7000-8000-000000000001", "00000000-0000-7000-8000-0000000000a1", "local"

SELECT tenant_id, old_id, new_id, old_state, mac FROM ormpp_dualwrite_ids
			WHERE tbl = $1 AND old_id IN ($2);
-- args: "golden_memo", "00000000-0000-7000-8000-000000000001"

SELECT tenant_id, geo, 0 FROM "golden_note" WHERE "id" = $1 AND tenant_id = $2 AND "geo" = $3 FOR UPDATE;
-- args: "00000000-0000-7000-8000-000000000001", "00000000-0000-7000-8000-0000000000a1", "local"

SELECT tenant_id, geo, 0 FROM "golden_note" WHERE "id" = $1 AND tenant_id = $2 FOR UPDATE;
-- args: "00000000-0000-7000-8000-000000000001", "00000000-0000-7000-8000-0000000000a1"

INSERT INTO "golden_note" ("id", "title", "body", "tenant_id", "geo") VALUES ($1, $2, $3, $4, $5) ON CONFLICT ("id") DO UPDATE SET "title" = excluded."title", "body" = excluded."body", "tenant_id" = excluded."tenant_id", "geo" = excluded."geo" WHERE "golden_note".tenant_id = excluded.tenant_id;
-- args: "00000000-0000-7000-8000-000000000001", "Titel", "Text", "00000000-0000-7000-8000-0000000000a1", "local"

INSERT INTO ormpp_dualwrite_ids (tbl, tenant_id, old_id, new_id, old_state, mac)
		VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT (tbl, tenant_id, old_id) DO UPDATE SET
		new_id = excluded.new_id, old_state = excluded.old_state, mac = excluded.mac;
-- args: "golden_memo", "00000000-0000-7000-8000-0000000000a1", "00000000-0000-7000-8000-000000000001", "00000000-0000-7000-8000-000000000001", "96426dd9c15a6b634714bd6d255af41bee43c408e5d7f5617de13b7c10c16cf0", "737461746963:3601e4a96763f2f4dd82757be07b431c75e08664f002c683f284be8de9df89da"

COMMIT;

BEGIN;

DELETE FROM ormpp_dualwrite_queue
		WHERE id = $1 AND tbl = $2 AND pk = $3 AND tenant_id = $4 AND geo = $5 RETURNING op;
-- args: 2, "golden_memo", "00000000-0000-7000-8000-000000000002", "00000000-0000-7000-8000-0000000000a1", "local"

SELECT "id", "name", "body", "tenant_id", "geo" FROM "golden_memo" WHERE "id" = $1 AND tenant_id = $2 AND "geo" = $3 ORDER BY "id", geo LIMIT 500 FOR UPDATE;
-- args: "00000000-0000-7000-8000-000000000002", "00000000-0000-7000-8000-0000000000a1", "local"

SELECT tenant_id, old_id, new_id, old_state, mac FROM ormpp_dualwrite_ids
			WHERE tbl = $1 AND old_id IN ($2);
-- args: "golden_memo", "00000000-0000-7000-8000-000000000002"

SELECT tenant_id, geo, 0 FROM "golden_note" WHERE "id" = $1 AND tenant_id = $2 AND "geo" = $3 FOR UPDATE;
-- args: "00000000-0000-7000-8000-000000000002", "00000000-0000-7000-8000-0000000000a1", "local"

INSERT INTO "golden_note" ("id", "title", "body", "tenant_id", "geo") VALUES ($1, $2, $3, $4, $5) ON CONFLICT ("id") DO UPDATE SET "title" = excluded."title", "body" = excluded."body", "tenant_id" = excluded."tenant_id", "geo" = excluded."geo" WHERE "golden_note".tenant_id = excluded.tenant_id;
-- args: "00000000-0000-7000-8000-000000000002", "Titel", "Text", "00000000-0000-7000-8000-0000000000a1", "local"

INSERT INTO ormpp_dualwrite_ids (tbl, tenant_id, old_id, new_id, old_state, mac)
		VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT (tbl, tenant_id, old_id) DO UPDATE SET
		new_id = excluded.new_id, old_state = excluded.old_state, mac = excluded.mac;
-- args: "golden_memo", "00000000-0000-7000-8000-0000000000a1", "00000000-0000-7000-8000-000000000002", "00000000-0000-7000-8000-000000000002", "ccb93e89d7ba4bf3f5f137847cdd32aa3b5d7d18d9a891c86e54abee2ae12418", "737461746963:a8a76296ce5ee9a75b133041f06d58da7de52975164a22910cee31f0257844a8"

COMMIT;

BEGIN;

DELETE FROM ormpp_dualwrite_queue
		WHERE id = $1 AND tbl = $2 AND pk = $3 AND tenant_id = $4 AND geo = $5 RETURNING op;
-- args: 3, "golden_memo", "00000000-0000-7000-8000-000000000003", "00000000-0000-7000-8000-0000000000a1", "local"

SELECT "id", "name", "body", "tenant_id", "geo" FROM "golden_memo" WHERE "id" = $1 AND tenant_id = $2 AND "geo" = $3 ORDER BY "id", geo LIMIT 500 FOR UPDATE;
-- args: "00000000-0000-7000-8000-000000000003", "00000000-0000-7000-8000-0000000000a1", "local"

SELECT "id", "name", "body", "tenant_id", "geo" FROM "golden_memo" WHERE "id" = $1 AND tenant_id = $2 ORDER BY "id", geo LIMIT 500 FOR UPDATE;
-- args: "00000000-0000-7000-8000-000000000003", "00000000-0000-7000-8000-0000000000a1"

SELECT tenant_id, old_id, new_id, old_state, mac FROM ormpp_dualwrite_ids
			WHERE tbl = $1 AND old_id IN ($2);
-- args: "golden_memo", "00000000-0000-7000-8000-000000000003"

SELECT tenant_id, geo, 0 FROM "golden_note" WHERE "id" = $1 AND tenant_id = $2 AND "geo" = $3 FOR UPDATE;
-- args: "00000000-0000-7000-8000-000000000003", "00000000-0000-7000-8000-0000000000a1", "local"

SELECT "id" FROM "golden_note" WHERE "id" = $1 AND tenant_id = $2 AND "geo" = $3 FOR UPDATE;
-- args: "00000000-0000-7000-8000-000000000003", "00000000-0000-7000-8000-0000000000a1", "local"

DELETE FROM "golden_note" WHERE "id" = $1 AND tenant_id = $2 AND "geo" = $3;
-- args: "00000000-0000-7000-8000-000000000003", "00000000-0000-7000-8000-0000000000a1", "local"

DELETE FROM ormpp_dualwrite_ids
		WHERE tbl = $1 AND tenant_id = $2 AND old_id = $3;
-- args: "golden_memo", "00000000-0000-7000-8000-0000000000a1", "00000000-0000-7000-8000-000000000003"

COMMIT;

SELECT q.id, q.tbl, q.pk, q.op, q.tenant_id, q.geo, q.attempts FROM ormpp_dualwrite_queue q
		WHERE q.tbl IN ($1) AND q.id > $2 AND NOT EXISTS (SELECT 1 FROM ormpp_dualwrite_queue f
	WHERE f.attempts > 0 AND f.tbl = q.tbl AND f.pk = q.pk AND f.id <= q.id
	AND (f.tenant_id = q.tenant_id OR f.tenant_id = '' OR q.tenant_id = '') AND f.retry_at > $3)
		ORDER BY q.id LIMIT 200;
-- args: "golden_memo", 3, "<time>"
