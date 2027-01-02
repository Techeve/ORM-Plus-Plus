UPDATE "golden_user" SET "email" = $1, "name" = $2 WHERE "id" = $3 AND tenant_id = $4;
-- args: "a@b.test", "Ada", "00000000-0000-7000-8000-000000000002", "00000000-0000-7000-8000-0000000000a1"
