SELECT 1 FROM "golden_user" WHERE "email" = $1 AND "tenant_id" = $2 AND "id" <> $3 AND "geo" = 'eu';
-- args: "a@b.test", "00000000-0000-7000-8000-0000000000a1", "00000000-0000-7000-8000-000000000002"

SELECT 1 FROM "golden_user" WHERE "email" = $1 AND "tenant_id" = $2 AND "id" = $3 AND "geo" = 'eu';
-- args: "a@b.test", "00000000-0000-7000-8000-0000000000a1", "00000000-0000-7000-8000-000000000002"

BEGIN;

UPDATE "golden_user" SET "email" = $1, "name" = $2 WHERE "id" = $3 AND tenant_id = $4 AND "geo" = 'eu';
-- args: "a@b.test", "Ada", "00000000-0000-7000-8000-000000000002", "00000000-0000-7000-8000-0000000000a1"

INSERT INTO "golden_user" ("id", "email", "name", "tenant_id", "geo") VALUES ($1, $2, $3, $4, $5);
-- args: "00000000-0000-7000-8000-000000000002", "a@b.test", "Ada", "00000000-0000-7000-8000-0000000000a1", "eu"

COMMIT;

INSERT INTO "golden_setting" ("id", "name", "value", "geo") VALUES ($1, $2, $3, $4) ON CONFLICT ("id") DO UPDATE SET "name" = excluded."name", "value" = excluded."value";
-- args: "00000000-0000-7000-8000-000000000009", "n", "v", "eu"

-- mit Versionsspalte und Vorgaben
BEGIN;

SELECT 1 FROM "golden_user" WHERE "id" = $1 AND tenant_id = $2 AND "geo" = 'eu' FOR KEY SHARE;
-- args: "00000000-0000-7000-8000-000000000002", "00000000-0000-7000-8000-0000000000a1"

SELECT 1 FROM "golden_user" WHERE "id" = $1 AND tenant_id = $2 AND "geo" = 'eu' FOR KEY SHARE;
-- args: "00000000-0000-7000-8000-000000000003", "00000000-0000-7000-8000-0000000000a1"

UPDATE "golden_project" SET "title" = $1, "status" = COALESCE(NULLIF($2, ''), "golden_project"."status"), "reviewer" = $3, "labels" = $4, "note" = $5, "count" = $6, "score" = $7, "active" = $8, "payload" = $9, "version" = "golden_project"."version" + 1, "created_at" = COALESCE(NULLIF($10, ''), "golden_project"."created_at"), "updated_at" = $11 WHERE "id" = $12 AND tenant_id = $13 AND "geo" = 'eu' RETURNING "status", "count", "version", "created_at";
-- args: "Plan", "", "00000000-0000-7000-8000-000000000003", "[\"a\",\"b\"]", NULL, 0, 1.5, 1, x'010203', "", "<time>", "00000000-0000-7000-8000-000000000001", "00000000-0000-7000-8000-0000000000a1"

COMMIT;
