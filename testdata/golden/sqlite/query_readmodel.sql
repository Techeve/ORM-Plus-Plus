SELECT "customer", "total", "state", "secret", "id", "aggregate_seq" FROM "golden_order" WHERE tenant_id = ? AND "customer" = ? ORDER BY "total" DESC NULLS FIRST LIMIT 5;
-- args: "00000000-0000-7000-8000-0000000000a1", "00000000-0000-7000-8000-000000000001"
