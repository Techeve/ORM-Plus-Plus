SELECT "id", "title", "status", "owner", "reviewer", "labels", "note", "count", "score", "active", "payload", "version", "created_at", "updated_at" FROM "golden_project" WHERE "id" = $1 AND tenant_id = $2;
-- args: "00000000-0000-7000-8000-000000000001", "00000000-0000-7000-8000-0000000000a1"

SELECT "id", "name", "value" FROM "golden_setting" WHERE "id" = $1;
-- args: "00000000-0000-7000-8000-000000000001"

BEGIN;

SELECT "id", "title", "status", "owner", "reviewer", "labels", "note", "count", "score", "active", "payload", "version", "created_at", "updated_at" FROM "golden_project" WHERE "id" = $1 AND tenant_id = $2 FOR UPDATE;
-- args: "00000000-0000-7000-8000-000000000001", "00000000-0000-7000-8000-0000000000a1"

ROLLBACK;
