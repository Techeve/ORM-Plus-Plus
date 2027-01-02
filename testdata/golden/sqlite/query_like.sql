SELECT "id", "title", "status", "owner", "reviewer", "labels", "note", "count", "score", "active", "payload", "version", "created_at", "updated_at" FROM "golden_project" WHERE tenant_id = ? AND ormpp_lower("title") LIKE ormpp_lower(?) ESCAPE '\';
-- args: "00000000-0000-7000-8000-0000000000a1", "An%_"

SELECT "id", "email", "name" FROM "golden_user" WHERE tenant_id = ? AND ("name" COLLATE NOCASE >= ? AND "name" COLLATE NOCASE < ?);
-- args: "00000000-0000-7000-8000-0000000000a1", "ab_%", "ab_&"

SELECT "id", "email", "name" FROM "golden_user" WHERE tenant_id = ? AND "name" IS NOT NULL;
-- args: "00000000-0000-7000-8000-0000000000a1"
