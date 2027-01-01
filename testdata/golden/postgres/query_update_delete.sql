UPDATE "golden_project" SET "status" = $1, "note" = $2, "labels" = $3, "version" = "version" + 1, "updated_at" = $4 WHERE tenant_id = $5 AND "status" = $6;
-- args: "published", NULL, "[\"x\"]", "<time>", "00000000-0000-7000-8000-0000000000a1", "draft"

DELETE FROM "golden_project" WHERE tenant_id = $1 AND "count" < $2;
-- args: "00000000-0000-7000-8000-0000000000a1", 1
