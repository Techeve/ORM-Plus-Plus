SELECT "id", "title", "status", "owner", "reviewer", "labels", "note", "count", "score", "active", "payload", "version", "created_at", "updated_at" FROM "golden_project" WHERE tenant_id = $1 AND "title" = $2 AND "status" <> $3 AND "count" > $4 AND "score" >= $5 AND "version" < $6 AND "created_at" <= $7;
-- args: "00000000-0000-7000-8000-0000000000a1", "a", "draft", 1, 1.5, 9, "2001-02-03T04:05:06.700000000Z"

SELECT "id", "title", "status", "owner", "reviewer", "labels", "note", "count", "score", "active", "payload", "version", "created_at", "updated_at" FROM "golden_project" WHERE tenant_id = $1 AND "id" = $2 AND "owner" = $3 AND "active" = $4;
-- args: "00000000-0000-7000-8000-0000000000a1", "00000000-0000-7000-8000-000000000001", "00000000-0000-7000-8000-000000000002", 1
