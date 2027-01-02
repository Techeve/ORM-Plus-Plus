BEGIN;

SELECT 1 FROM "golden_user" WHERE "email" = ? AND "tenant_id" = ? AND "id" <> ?;
-- args: "a@b.test", "00000000-0000-7000-8000-0000000000a1", "00000000-0000-7000-8000-000000000002"

UPDATE "golden_user" SET "email" = ?, "name" = ? WHERE "id" = ? AND tenant_id = ?;
-- args: "a@b.test", "Ada", "00000000-0000-7000-8000-000000000002", "00000000-0000-7000-8000-0000000000a1"

COMMIT;
