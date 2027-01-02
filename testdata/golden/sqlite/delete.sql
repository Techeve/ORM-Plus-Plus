DELETE FROM "golden_project" WHERE "id" = ? AND tenant_id = ?;
-- args: "00000000-0000-7000-8000-000000000001", "00000000-0000-7000-8000-0000000000a1"

-- mit Verweisen auf das Ziel
BEGIN;

SELECT "id" FROM "golden_user" WHERE "id" = ? AND tenant_id = ?;
-- args: "00000000-0000-7000-8000-000000000002", "00000000-0000-7000-8000-0000000000a1"

SELECT "id", "tenant_id" FROM "golden_project" WHERE "owner" IN (?) AND "tenant_id" = ?;
-- args: "00000000-0000-7000-8000-000000000002", "00000000-0000-7000-8000-0000000000a1"

DELETE FROM "golden_user" WHERE "id" = ? AND tenant_id = ?;
-- args: "00000000-0000-7000-8000-000000000002", "00000000-0000-7000-8000-0000000000a1"

UPDATE "golden_project" SET "reviewer" = NULL WHERE "reviewer" IN (?) AND "tenant_id" = ?;
-- args: "00000000-0000-7000-8000-000000000002", "00000000-0000-7000-8000-0000000000a1"

COMMIT;
