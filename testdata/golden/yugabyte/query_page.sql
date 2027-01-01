SELECT "id", "title", "status", "owner", "reviewer", "labels", "note", "count", "score", "active", "payload", "version", "created_at", "updated_at" FROM "golden_project" WHERE tenant_id = $1 ORDER BY "title" ASC, "reviewer" DESC, "note" ASC LIMIT 10 OFFSET 20;
-- args: "00000000-0000-7000-8000-0000000000a1"

SELECT "id", "title", "status", "owner", "reviewer", "labels", "note", "count", "score", "active", "payload", "version", "created_at", "updated_at" FROM "golden_project" WHERE tenant_id = $1 LIMIT ALL OFFSET 5;
-- args: "00000000-0000-7000-8000-0000000000a1"

SELECT "id", "email", "name" FROM "golden_user" WHERE tenant_id = $1 ORDER BY lower("name" COLLATE "C") DESC LIMIT 1;
-- args: "00000000-0000-7000-8000-0000000000a1"
