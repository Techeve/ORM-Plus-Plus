SELECT "id", "title", "status", "owner", "reviewer", "labels", "note", "count", "score", "active", "payload", "version", "created_at", "updated_at" FROM "golden_project" WHERE tenant_id = $1 AND ("title" = $2 OR ("active" = $3 AND NOT ("note" IS NULL)));
-- args: "00000000-0000-7000-8000-0000000000a1", "a", 0

SELECT "id", "title", "status", "owner", "reviewer", "labels", "note", "count", "score", "active", "payload", "version", "created_at", "updated_at" FROM "golden_project" WHERE tenant_id = $1 AND 1 = 0;
-- args: "00000000-0000-7000-8000-0000000000a1"

SELECT "id", "title", "status", "owner", "reviewer", "labels", "note", "count", "score", "active", "payload", "version", "created_at", "updated_at" FROM "golden_project" WHERE tenant_id = $1 AND 1 = 1;
-- args: "00000000-0000-7000-8000-0000000000a1"
