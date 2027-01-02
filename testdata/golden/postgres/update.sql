BEGIN;

SELECT 1 FROM "golden_user" WHERE "id" = $1 AND tenant_id = $2 FOR KEY SHARE;
-- args: "00000000-0000-7000-8000-000000000003", "00000000-0000-7000-8000-0000000000a1"

UPDATE "golden_project" SET "title" = $1, "status" = $2, "reviewer" = $3, "labels" = $4, "note" = $5, "count" = $6, "score" = $7, "active" = $8, "payload" = $9, "version" = $10, "created_at" = $11, "updated_at" = $12 WHERE "id" = $13 AND tenant_id = $14 AND "version" = $15;
-- args: "Plan", "published", "00000000-0000-7000-8000-000000000003", "[\"a\",\"b\"]", NULL, 0, 1.5, 1, x'010203', 5, "0001-01-01T00:00:00.000000000Z", "<time>", "00000000-0000-7000-8000-000000000001", "00000000-0000-7000-8000-0000000000a1", 4

COMMIT;
