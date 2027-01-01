BEGIN;

SELECT aggregate_seq, geo, tenant_id, event_id FROM "golden_order_events" WHERE aggregate_id = ? AND tenant_id = ? ORDER BY aggregate_seq DESC LIMIT 1;
-- args: "00000000-0000-7000-8000-000000000021", "00000000-0000-7000-8000-0000000000a1"

SELECT COALESCE(MAX(seq), 0) FROM "golden_order_events" WHERE "geo" = ?;
-- args: "local"

INSERT INTO "golden_order_events" ("aggregate_id", "aggregate_seq", "geo", "event_id", "occurred_at", "type_id", "data", "tenant_id", "seq") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?);
-- args: "00000000-0000-7000-8000-000000000021", 1, "local", "<id>", "<time>", 1, "{\"Customer\":[0,0,0,0,0,0,112,0,128,0,0,0,0,0,0,2],\"Total\":12}", "00000000-0000-7000-8000-0000000000a1", 1

INSERT INTO "golden_order_events" ("aggregate_id", "aggregate_seq", "geo", "event_id", "occurred_at", "type_id", "data", "tenant_id", "seq") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?);
-- args: "00000000-0000-7000-8000-000000000021", 2, "local", "<id>", "<time>", 2, "{\"Carrier\":\"post\"}", "00000000-0000-7000-8000-0000000000a1", 2

INSERT INTO "golden_order" ("id", "customer", "total", "state", "secret", "tenant_id", "geo", "aggregate_seq") VALUES (?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT ("id") DO UPDATE SET "customer" = excluded."customer", "total" = excluded."total", "state" = excluded."state", "secret" = excluded."secret", "tenant_id" = excluded."tenant_id", "geo" = excluded."geo", "aggregate_seq" = excluded."aggregate_seq" WHERE "golden_order"."aggregate_seq" < excluded."aggregate_seq" AND "golden_order".tenant_id = excluded.tenant_id;
-- args: "00000000-0000-7000-8000-000000000021", "00000000-0000-7000-8000-000000000002", 12, "shipped by post", "", "00000000-0000-7000-8000-0000000000a1", "local", 2

COMMIT;
