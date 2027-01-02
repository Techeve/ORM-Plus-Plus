BEGIN;

SELECT 1 FROM "golden_user" WHERE "id" = ? AND tenant_id = ?;
-- args: "00000000-0000-7000-8000-000000000003", "00000000-0000-7000-8000-0000000000a1"

UPDATE "golden_project" SET "title" = ?, "status" = ?, "reviewer" = ?, "labels" = ?, "note" = ?, "count" = ?, "score" = ?, "active" = ?, "payload" = ?, "version" = ?, "created_at" = ?, "updated_at" = ? WHERE "id" = ? AND tenant_id = ? AND "version" = ?;
-- args: "Plan", "published", "00000000-0000-7000-8000-000000000003", "[\"a\",\"b\"]", NULL, 0, 1.5, 1, x'010203', 5, "0001-01-01T00:00:00.000000000Z", "<time>", "00000000-0000-7000-8000-000000000001", "00000000-0000-7000-8000-0000000000a1", 4

COMMIT;
