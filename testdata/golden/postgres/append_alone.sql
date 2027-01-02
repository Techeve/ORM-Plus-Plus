BEGIN;

SELECT 1 FROM "golden_order" WHERE "id" = $1 AND tenant_id = $2 AND "geo" = $3 FOR NO KEY UPDATE;
-- args: "00000000-0000-7000-8000-000000000021", "00000000-0000-7000-8000-0000000000a1", "local"

SELECT pg_catalog.pg_advisory_xact_lock($1);
-- args: 2578729583679360934

WITH pos AS (SELECT (SELECT COALESCE(MAX(seq), 0) FROM "golden_order_events" WHERE "geo" = $1) AS top WHERE (SELECT COUNT((SELECT 1 FROM "golden_order_events" AS held WHERE ("geo" || '') = $2
	AND held.aggregate_id = w.id AND held.aggregate_seq = w.seq AND held.event_id = w.event))
	FROM unnest($3::text[], $4::bigint[], $5::text[]) AS w(id, seq, event)) = $6),
log AS (INSERT INTO "golden_order_events" (aggregate_id, aggregate_seq, geo, event_id, occurred_at, type_id, data, tenant_id, seq)
	SELECT aggregate_id, aggregate_seq, geo, event_id, occurred_at, type_id, data, tenant_id, pos.top + n FROM pos, unnest($7::TEXT[], $8::BIGINT[], $9::TEXT[], $10::TEXT[], $11::TEXT[], $12::BIGINT[], $13::TEXT[], $14::TEXT[]) WITH ORDINALITY AS e(aggregate_id, aggregate_seq, geo, event_id, occurred_at, type_id, data, tenant_id, n)),
state AS (INSERT INTO "golden_order" ("id", "customer", "total", "state", "secret", "tenant_id", "geo", "aggregate_seq") SELECT s.* FROM pos, unnest($15::TEXT[], $16::TEXT[], $17::BIGINT[], $18::TEXT[], $19::TEXT[], $20::TEXT[], $21::TEXT[], $22::BIGINT[]) AS s ON CONFLICT ("id") DO UPDATE SET "customer" = excluded."customer", "total" = excluded."total", "state" = excluded."state", "secret" = excluded."secret", "tenant_id" = excluded."tenant_id", "geo" = excluded."geo", "aggregate_seq" = excluded."aggregate_seq" WHERE "golden_order"."aggregate_seq" < excluded."aggregate_seq" AND "golden_order".tenant_id = excluded.tenant_id)
SELECT top FROM pos;
-- args: "local", "local", ["00000000-0000-7000-8000-000000000021"], [2], ["00000000-0000-7000-8000-000000000023"], 1, ["00000000-0000-7000-8000-000000000021"], [3], ["local"], ["00000000-0000-7000-8000-000000000022"], ["2001-02-03T04:05:06.700000000Z"], [1], ["{}"], ["00000000-0000-7000-8000-0000000000a1"], ["00000000-0000-7000-8000-000000000021"], ["00000000-0000-7000-8000-000000000002"], [12], ["placed"], [""], ["00000000-0000-7000-8000-0000000000a1"], ["local"], [3]

COMMIT;
