SELECT aggregate_seq, geo, tenant_id, event_id FROM "golden_order_events" WHERE aggregate_id = $1 AND tenant_id = $2 ORDER BY aggregate_seq DESC LIMIT 1;
-- args: "00000000-0000-7000-8000-000000000021", "00000000-0000-7000-8000-0000000000a1"

BEGIN;

SELECT pg_catalog.set_config('lock_timeout', NULL, true), pg_catalog.pg_advisory_xact_lock($1),
		pg_catalog.set_config('lock_timeout', $2, true), pg_catalog.set_config('statement_timeout', $3, true);
-- args: 2578729583679360934, "1000ms", "5000ms"

WITH pos AS (SELECT (SELECT COALESCE(MAX(seq), 0) FROM "golden_order_events" WHERE "geo" = $1) AS top),
log AS (INSERT INTO "golden_order_events" (aggregate_id, aggregate_seq, geo, event_id, occurred_at, type_id, data, tenant_id, seq)
	SELECT aggregate_id, aggregate_seq, geo, event_id, occurred_at, type_id, data, tenant_id, pos.top + n FROM pos, unnest($2::TEXT[], $3::BIGINT[], $4::TEXT[], $5::TEXT[], $6::TEXT[], $7::BIGINT[], $8::TEXT[], $9::TEXT[]) WITH ORDINALITY AS e(aggregate_id, aggregate_seq, geo, event_id, occurred_at, type_id, data, tenant_id, n)),
state AS (INSERT INTO "golden_order" ("id", "customer", "total", "state", "secret", "tenant_id", "geo", "aggregate_seq") SELECT s.* FROM pos, unnest($10::TEXT[], $11::TEXT[], $12::BIGINT[], $13::TEXT[], $14::TEXT[], $15::TEXT[], $16::TEXT[], $17::BIGINT[]) AS s ON CONFLICT ("id") DO UPDATE SET "customer" = excluded."customer", "total" = excluded."total", "state" = excluded."state", "secret" = excluded."secret", "tenant_id" = excluded."tenant_id", "geo" = excluded."geo", "aggregate_seq" = excluded."aggregate_seq" WHERE "golden_order"."aggregate_seq" < excluded."aggregate_seq" AND "golden_order".tenant_id = excluded.tenant_id)
SELECT top FROM pos;
-- args: "local", ["00000000-0000-7000-8000-000000000021", "00000000-0000-7000-8000-000000000021"], [1, 2], ["local", "local"], ["<id>", "<id>"], ["<time>", "<time>"], [1, 2], ["{\"Customer\":[0,0,0,0,0,0,112,0,128,0,0,0,0,0,0,2],\"Total\":12}", "{\"Carrier\":\"post\"}"], ["00000000-0000-7000-8000-0000000000a1", "00000000-0000-7000-8000-0000000000a1"], ["00000000-0000-7000-8000-000000000021"], ["00000000-0000-7000-8000-000000000002"], [12], ["shipped by post"], [""], ["00000000-0000-7000-8000-0000000000a1"], ["local"], [2]

COMMIT;
