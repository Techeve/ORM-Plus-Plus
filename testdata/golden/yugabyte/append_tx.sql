BEGIN;

SAVEPOINT ormpp_set;

SELECT aggregate_seq, geo, tenant_id, event_id FROM "golden_order_events" WHERE aggregate_id = $1 AND tenant_id = $2 ORDER BY aggregate_seq DESC LIMIT 1;
-- args: "00000000-0000-7000-8000-000000000021", "00000000-0000-7000-8000-0000000000a1"

SELECT 1 FROM "golden_order" WHERE "id" = $1 AND tenant_id = $2 AND "geo" = $3 FOR NO KEY UPDATE;
-- args: "00000000-0000-7000-8000-000000000021", "00000000-0000-7000-8000-0000000000a1", "local"

SELECT pg_catalog.pg_advisory_xact_lock($1);
-- args: 2578729583679360934

SELECT (SELECT COUNT(*) FROM "golden_order_events"
		WHERE aggregate_id = $1 AND aggregate_seq = $2 AND event_id = $3 AND "geo" = $4), COALESCE(MAX(seq), 0)
		FROM "golden_order_events" WHERE "geo" = $5;
-- args: "00000000-0000-7000-8000-000000000021", 2, "00000000-0000-7000-8000-000000000023", "local", "local"

INSERT INTO "golden_order_events" ("aggregate_id", "aggregate_seq", "geo", "event_id", "occurred_at", "type_id", "data", "tenant_id", "seq") VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9);
-- args: "00000000-0000-7000-8000-000000000021", 3, "local", "<id>", "<time>", 2, "{\"Carrier\":\"post\"}", "00000000-0000-7000-8000-0000000000a1", 8

INSERT INTO "golden_order" ("id", "customer", "total", "state", "secret", "tenant_id", "geo", "aggregate_seq") VALUES ($1, $2, $3, $4, $5, $6, $7, $8) ON CONFLICT ("id") DO UPDATE SET "customer" = excluded."customer", "total" = excluded."total", "state" = excluded."state", "secret" = excluded."secret", "tenant_id" = excluded."tenant_id", "geo" = excluded."geo", "aggregate_seq" = excluded."aggregate_seq" WHERE "golden_order"."aggregate_seq" < excluded."aggregate_seq" AND "golden_order".tenant_id = excluded.tenant_id;
-- args: "00000000-0000-7000-8000-000000000021", NULL, 0, "shipped by post", "", "00000000-0000-7000-8000-0000000000a1", "local", 3

RELEASE SAVEPOINT ormpp_set;

COMMIT;
