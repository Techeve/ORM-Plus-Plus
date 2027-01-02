INSERT INTO "golden_user" ("id", "email", "name", "tenant_id", "geo") VALUES (?, ?, ?, ?, ?) ON CONFLICT ("id") DO UPDATE SET "email" = excluded."email", "name" = excluded."name" WHERE "golden_user"."tenant_id" = excluded."tenant_id";
-- args: "00000000-0000-7000-8000-000000000002", "a@b.test", "Ada", "00000000-0000-7000-8000-0000000000a1", "local"

INSERT INTO "golden_setting" ("id", "name", "value", "geo") VALUES (?, ?, ?, ?) ON CONFLICT ("id") DO UPDATE SET "name" = excluded."name", "value" = excluded."value";
-- args: "00000000-0000-7000-8000-000000000009", "n", "v", "local"

-- mit Versionsspalte und Vorgaben
BEGIN;

SELECT 1 FROM "golden_user" WHERE "id" = ? AND tenant_id = ?;
-- args: "00000000-0000-7000-8000-000000000002", "00000000-0000-7000-8000-0000000000a1"

SELECT 1 FROM "golden_user" WHERE "id" = ? AND tenant_id = ?;
-- args: "00000000-0000-7000-8000-000000000003", "00000000-0000-7000-8000-0000000000a1"

INSERT INTO "golden_project" ("id", "title", "status", "owner", "reviewer", "labels", "note", "count", "score", "active", "payload", "version", "created_at", "updated_at", "tenant_id", "geo") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT ("id") DO UPDATE SET "title" = excluded."title", "status" = COALESCE(NULLIF(?, ''), "golden_project"."status"), "reviewer" = excluded."reviewer", "labels" = excluded."labels", "note" = excluded."note", "count" = ?, "score" = excluded."score", "active" = excluded."active", "payload" = excluded."payload", "version" = "golden_project"."version" + 1, "created_at" = COALESCE(NULLIF(?, ''), "golden_project"."created_at"), "updated_at" = excluded."updated_at" WHERE "golden_project"."tenant_id" = excluded."tenant_id" RETURNING "status", "count", "version", "created_at";
-- args: "00000000-0000-7000-8000-000000000001", "Plan", "draft", "00000000-0000-7000-8000-000000000002", "00000000-0000-7000-8000-000000000003", "[\"a\",\"b\"]", NULL, 1, 1.5, 1, x'010203', 0, "<time>", "<time>", "00000000-0000-7000-8000-0000000000a1", "local", "", 0, ""

COMMIT;
