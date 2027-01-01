SELECT 1 FROM "golden_user" WHERE "email" = ? AND "tenant_id" = ? AND "id" <> ? AND "geo" = 'eu';
-- args: "a@b.test", "00000000-0000-7000-8000-0000000000a1", "00000000-0000-7000-8000-000000000002"

SELECT 1 FROM "golden_user" WHERE "email" = ? AND "tenant_id" = ? AND "id" = ? AND "geo" = 'eu';
-- args: "a@b.test", "00000000-0000-7000-8000-0000000000a1", "00000000-0000-7000-8000-000000000002"

BEGIN;

UPDATE "golden_user" SET "email" = ?, "name" = ? WHERE "id" = ? AND tenant_id = ? AND "geo" = 'eu';
-- args: "a@b.test", "Ada", "00000000-0000-7000-8000-000000000002", "00000000-0000-7000-8000-0000000000a1"

INSERT INTO "golden_user" ("id", "email", "name", "tenant_id", "geo") VALUES (?, ?, ?, ?, ?);
-- args: "00000000-0000-7000-8000-000000000002", "a@b.test", "Ada", "00000000-0000-7000-8000-0000000000a1", "eu"

COMMIT;

INSERT INTO "golden_setting" ("id", "name", "value", "geo") VALUES (?, ?, ?, ?) ON CONFLICT ("id") DO UPDATE SET "name" = excluded."name", "value" = excluded."value";
-- args: "00000000-0000-7000-8000-000000000009", "n", "v", "eu"

-- mit Versionsspalte und Vorgaben
BEGIN;

SELECT 1 FROM "golden_user" WHERE "id" = ? AND tenant_id = ? AND "geo" = 'eu';
-- args: "00000000-0000-7000-8000-000000000002", "00000000-0000-7000-8000-0000000000a1"

SELECT 1 FROM "golden_user" WHERE "id" = ? AND tenant_id = ? AND "geo" = 'eu';
-- args: "00000000-0000-7000-8000-000000000003", "00000000-0000-7000-8000-0000000000a1"

UPDATE "golden_project" SET "title" = ?, "status" = COALESCE(NULLIF(?, ''), "golden_project"."status"), "reviewer" = ?, "labels" = ?, "note" = ?, "count" = ?, "score" = ?, "active" = ?, "payload" = ?, "version" = "golden_project"."version" + 1, "created_at" = COALESCE(NULLIF(?, ''), "golden_project"."created_at"), "updated_at" = ? WHERE "id" = ? AND tenant_id = ? AND "geo" = 'eu' RETURNING "status", "count", "version", "created_at";
-- args: "Plan", "", "00000000-0000-7000-8000-000000000003", "[\"a\",\"b\"]", NULL, 0, 1.5, 1, x'010203', "", "<time>", "00000000-0000-7000-8000-000000000001", "00000000-0000-7000-8000-0000000000a1"

COMMIT;
