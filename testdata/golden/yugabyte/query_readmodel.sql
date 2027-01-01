SELECT "customer", "total", "state", "secret", "id", "aggregate_seq" FROM "golden_order" WHERE tenant_id = $1 AND "customer" = $2 ORDER BY "total" DESC LIMIT 5;
-- args: "00000000-0000-7000-8000-0000000000a1", "00000000-0000-7000-8000-000000000001"
