SELECT "id", "title", "status", "owner", "reviewer", "labels", "note", "count", "score", "active", "payload", "version", "created_at", "updated_at" FROM "golden_project" WHERE tenant_id = $1 AND "title" ILIKE $2;
-- args: "00000000-0000-7000-8000-0000000000a1", "An%_"

SELECT "id", "email", "name" FROM "golden_user" WHERE tenant_id = $1 AND (lower("name" COLLATE "C") >= $2 AND lower("name" COLLATE "C") < $3);
-- args: "00000000-0000-7000-8000-0000000000a1", "ab_%", "ab_&"

SELECT "id", "email", "name" FROM "golden_user" WHERE tenant_id = $1 AND "name" IS NOT NULL;
-- args: "00000000-0000-7000-8000-0000000000a1"
