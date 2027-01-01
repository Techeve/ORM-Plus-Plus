SELECT "id", "title", "status", "owner", "reviewer", "labels", "note", "count", "score", "active", "payload", "version", "created_at", "updated_at" FROM "golden_project" WHERE tenant_id = ? AND "title" = ? AND "status" <> ? AND "count" > ? AND "score" >= ? AND "version" < ? AND "created_at" <= ?;
-- args: "00000000-0000-7000-8000-0000000000a1", "a", "draft", 1, 1.5, 9, "2001-02-03T04:05:06.700000000Z"

SELECT "id", "title", "status", "owner", "reviewer", "labels", "note", "count", "score", "active", "payload", "version", "created_at", "updated_at" FROM "golden_project" WHERE tenant_id = ? AND "id" = ? AND "owner" = ? AND "active" = ?;
-- args: "00000000-0000-7000-8000-0000000000a1", "00000000-0000-7000-8000-000000000001", "00000000-0000-7000-8000-000000000002", 1
