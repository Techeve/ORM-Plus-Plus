SELECT "id", "title", "status", "owner", "reviewer", "labels", "note", "count", "score", "active", "payload", "version", "created_at", "updated_at" FROM "golden_project" WHERE tenant_id = ? AND "status" IN (?, ?);
-- args: "00000000-0000-7000-8000-0000000000a1", "draft", "published"

SELECT "id", "title", "status", "owner", "reviewer", "labels", "note", "count", "score", "active", "payload", "version", "created_at", "updated_at" FROM "golden_project" WHERE tenant_id = ? AND "id" IN (?, ?);
-- args: "00000000-0000-7000-8000-0000000000a1", "00000000-0000-7000-8000-000000000001", "00000000-0000-7000-8000-000000000002"

SELECT "id", "title", "status", "owner", "reviewer", "labels", "note", "count", "score", "active", "payload", "version", "created_at", "updated_at" FROM "golden_project" WHERE tenant_id = ? AND "count" IN (?, ?, ?) AND NOT ("score" IN (?));
-- args: "00000000-0000-7000-8000-0000000000a1", 1, 2, 3, 1.5

SELECT "id", "title", "status", "owner", "reviewer", "labels", "note", "count", "score", "active", "payload", "version", "created_at", "updated_at" FROM "golden_project" WHERE tenant_id = ? AND "active" IN (?) AND "created_at" IN (?);
-- args: "00000000-0000-7000-8000-0000000000a1", 1, "2001-02-03T04:05:06.700000000Z"

SELECT "id", "title", "status", "owner", "reviewer", "labels", "note", "count", "score", "active", "payload", "version", "created_at", "updated_at" FROM "golden_project" WHERE tenant_id = ? AND ("reviewer" IN (?) OR "reviewer" IS NULL);
-- args: "00000000-0000-7000-8000-0000000000a1", "00000000-0000-7000-8000-000000000001"

SELECT "id", "title", "status", "owner", "reviewer", "labels", "note", "count", "score", "active", "payload", "version", "created_at", "updated_at" FROM "golden_project" WHERE tenant_id = ? AND "reviewer" IS NULL;
-- args: "00000000-0000-7000-8000-0000000000a1"

SELECT "id", "title", "status", "owner", "reviewer", "labels", "note", "count", "score", "active", "payload", "version", "created_at", "updated_at" FROM "golden_project" WHERE tenant_id = ? AND 1 = 0;
-- args: "00000000-0000-7000-8000-0000000000a1"
