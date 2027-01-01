BEGIN;

SELECT pg_catalog.set_config('lock_timeout', NULL, true), pg_catalog.pg_advisory_xact_lock($1),
		pg_catalog.set_config('lock_timeout', $2, true), pg_catalog.set_config('statement_timeout', $3, true);
-- args: 2578729583679360934, "1000ms", NULL

WITH pos AS (SELECT (SELECT COALESCE(MAX(seq), 0) FROM "golden_order_events" WHERE "geo" = $1) AS top WHERE (SELECT COUNT((SELECT 1 FROM "golden_order_events" AS held WHERE ("geo" || '') = $2
	AND held.aggregate_id = w.id AND held.aggregate_seq = w.seq AND held.event_id = w.event))
	FROM unnest($3::text[], $4::bigint[], $5::text[]) AS w(id, seq, event)) = $6),
log AS (INSERT INTO "golden_order_events" (aggregate_id, aggregate_seq, geo, event_id, occurred_at, type_id, data, tenant_id, seq)
	SELECT aggregate_id, aggregate_seq, geo, event_id, occurred_at, type_id, data, tenant_id, pos.top + n FROM pos, unnest($7::TEXT[], $8::BIGINT[], $9::TEXT[], $10::TEXT[], $11::TEXT[], $12::BIGINT[], $13::TEXT[], $14::TEXT[]) WITH ORDINALITY AS e(aggregate_id, aggregate_seq, geo, event_id, occurred_at, type_id, data, tenant_id, n)),
state AS (INSERT INTO "golden_order" ("id", "customer", "total", "state", "secret", "tenant_id", "geo", "aggregate_seq") SELECT s.* FROM pos, unnest($15::TEXT[], $16::TEXT[], $17::BIGINT[], $18::TEXT[], $19::TEXT[], $20::TEXT[], $21::TEXT[], $22::BIGINT[]) AS s ON CONFLICT ("id") DO UPDATE SET "customer" = excluded."customer", "total" = excluded."total", "state" = excluded."state", "secret" = excluded."secret", "tenant_id" = excluded."tenant_id", "geo" = excluded."geo", "aggregate_seq" = excluded."aggregate_seq" WHERE "golden_order"."aggregate_seq" < excluded."aggregate_seq" AND "golden_order".tenant_id = excluded.tenant_id)
SELECT top FROM pos;
-- args: "local", "local", ["00000000-0000-7000-8000-000000000021", "00000000-0000-7000-8000-000000000031"], [2, 5], ["00000000-0000-7000-8000-000000000023", "00000000-0000-7000-8000-000000000033"], 2, ["00000000-0000-7000-8000-000000000021", "00000000-0000-7000-8000-000000000031", "00000000-0000-7000-8000-000000000041"], [3, 6, 1], ["local", "local", "local"], ["00000000-0000-7000-8000-000000000022", "00000000-0000-7000-8000-000000000032", "00000000-0000-7000-8000-000000000042"], ["2001-02-03T04:05:06.700000000Z", "2001-02-03T04:05:06.700000000Z", "2001-02-03T04:05:06.700000000Z"], [1, 1, 1], ["{}", "{}", "{}"], ["00000000-0000-7000-8000-0000000000a1", "00000000-0000-7000-8000-0000000000a1", "00000000-0000-7000-8000-0000000000a1"], ["00000000-0000-7000-8000-000000000021", "00000000-0000-7000-8000-000000000031", "00000000-0000-7000-8000-000000000041"], ["00000000-0000-7000-8000-000000000002", "00000000-0000-7000-8000-000000000002", "00000000-0000-7000-8000-000000000002"], [12, 12, 12], ["placed", "placed", "placed"], ["", "", ""], ["00000000-0000-7000-8000-0000000000a1", "00000000-0000-7000-8000-0000000000a1", "00000000-0000-7000-8000-0000000000a1"], ["local", "local", "local"], [3, 6, 1]

COMMIT;
