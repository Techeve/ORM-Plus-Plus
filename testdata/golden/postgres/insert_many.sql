BEGIN;

SELECT "id" FROM "golden_user" WHERE "id" IN ($1) AND tenant_id = $2 FOR KEY SHARE;
-- args: "00000000-0000-7000-8000-000000000002", "00000000-0000-7000-8000-0000000000a1"

SELECT "id" FROM "golden_user" WHERE "id" IN ($1) AND tenant_id = $2 FOR KEY SHARE;
-- args: "00000000-0000-7000-8000-000000000003", "00000000-0000-7000-8000-0000000000a1"

INSERT INTO "golden_project" ("id", "title", "status", "owner", "reviewer", "labels", "note", "count", "score", "active", "payload", "version", "created_at", "updated_at", "tenant_id", "geo") SELECT * FROM unnest($1::TEXT[], $2::TEXT[], $3::TEXT[], $4::TEXT[], $5::TEXT[], $6::JSONB[], $7::TEXT[], $8::BIGINT[], $9::DOUBLE PRECISION[], $10::BIGINT[], $11::BYTEA[], $12::BIGINT[], $13::TEXT[], $14::TEXT[], $15::TEXT[], $16::TEXT[]);
-- args: ["00000000-0000-7000-8000-000000000007", "00000000-0000-7000-8000-000000000008"], ["Plan", "Zweiter"], ["draft", "draft"], ["00000000-0000-7000-8000-000000000002", "00000000-0000-7000-8000-000000000002"], ["00000000-0000-7000-8000-000000000003", NULL], ["[\"a\",\"b\"]", "[\"a\",\"b\"]"], [NULL, NULL], [1, 1], [1.5, 1.5], [1, 1], [x'010203', x'010203'], [0, 0], ["<time>", "<time>"], ["<time>", "<time>"], ["00000000-0000-7000-8000-0000000000a1", "00000000-0000-7000-8000-0000000000a1"], ["local", "local"]

COMMIT;
