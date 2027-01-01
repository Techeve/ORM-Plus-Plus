SELECT "id" FROM "golden_place" WHERE "id" IN ($1) LIMIT 1;
-- args: "00000000-0000-7000-8000-000000000005"

INSERT INTO "golden_place" ("id", "name", "tenant_id", "geo", "geo_replicas") VALUES ($1, $2, $3, $4, $5);
-- args: "00000000-0000-7000-8000-000000000005", "Hafen", "00000000-0000-7000-8000-0000000000a1", "eu", "[\"us\"]"
