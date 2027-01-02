SELECT COUNT(*) FROM "golden_project" WHERE tenant_id = $1 AND "status" = $2;
-- args: "00000000-0000-7000-8000-0000000000a1", "draft"

SELECT EXISTS (SELECT 1 FROM "golden_project" WHERE tenant_id = $1 AND "status" = $2);
-- args: "00000000-0000-7000-8000-0000000000a1", "draft"

SELECT "id", "title", "status", "owner", "reviewer", "labels", "note", "count", "score", "active", "payload", "version", "created_at", "updated_at" FROM "golden_project" WHERE tenant_id = $1 AND "status" = $2 ORDER BY "title" ASC LIMIT 1;
-- args: "00000000-0000-7000-8000-0000000000a1", "draft"
