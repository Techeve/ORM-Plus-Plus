UPDATE "golden_project" SET "status" = ?, "note" = ?, "labels" = ?, "version" = "version" + 1, "updated_at" = ? WHERE tenant_id = ? AND "status" = ?;
-- args: "published", NULL, "[\"x\"]", "<time>", "00000000-0000-7000-8000-0000000000a1", "draft"

DELETE FROM "golden_project" WHERE tenant_id = ? AND "count" < ?;
-- args: "00000000-0000-7000-8000-0000000000a1", 1
