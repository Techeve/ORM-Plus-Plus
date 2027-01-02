BEGIN;

SELECT pg_catalog.pg_advisory_xact_lock($1);
-- args: 6471496468086432626

SELECT 1 FROM "golden_user" WHERE "email" = $1 AND "tenant_id" = $2 AND "id" <> $3;
-- args: "a@b.test", "00000000-0000-7000-8000-0000000000a1", "00000000-0000-7000-8000-000000000002"

UPDATE "golden_user" SET "email" = $1, "name" = $2 WHERE "id" = $3 AND tenant_id = $4;
-- args: "a@b.test", "Ada", "00000000-0000-7000-8000-000000000002", "00000000-0000-7000-8000-0000000000a1"

COMMIT;
