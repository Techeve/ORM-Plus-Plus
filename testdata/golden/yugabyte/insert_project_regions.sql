BEGIN;

SELECT 1 FROM "golden_user" WHERE "id" = $1 AND tenant_id = $2 AND "geo" = 'eu' FOR KEY SHARE;
-- args: "00000000-0000-7000-8000-000000000002", "00000000-0000-7000-8000-0000000000a1"

SELECT 1 FROM "golden_user" WHERE "id" = $1 AND tenant_id = $2 AND "geo" = 'eu' FOR KEY SHARE;
-- args: "00000000-0000-7000-8000-000000000003", "00000000-0000-7000-8000-0000000000a1"

SELECT 1 FROM "golden_project" WHERE "owner" = $1 AND "title" = $2 AND "tenant_id" = $3 AND "id" <> $4 AND "geo" = 'eu';
-- args: "00000000-0000-7000-8000-000000000002", "Plan", "00000000-0000-7000-8000-0000000000a1", "00000000-0000-7000-8000-000000000001"

INSERT INTO "golden_project" ("id", "title", "status", "owner", "reviewer", "labels", "note", "count", "score", "active", "payload", "version", "created_at", "updated_at", "tenant_id", "geo") VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16);
-- args: "00000000-0000-7000-8000-000000000001", "Plan", "draft", "00000000-0000-7000-8000-000000000002", "00000000-0000-7000-8000-000000000003", "[\"a\",\"b\"]", NULL, 1, 1.5, 1, x'010203', 0, "<time>", "<time>", "00000000-0000-7000-8000-0000000000a1", "eu"

COMMIT;
