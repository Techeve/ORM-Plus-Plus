BEGIN;

SELECT pg_catalog.set_config('lock_timeout', NULL, true), pg_catalog.pg_advisory_xact_lock($1),
		pg_catalog.set_config('lock_timeout', $2, true), pg_catalog.set_config('statement_timeout', $3, true);
-- args: 2578729583679360934, "1000ms", "5000ms"

WITH pos AS (SELECT (SELECT COALESCE(MAX(seq), 0) FROM "golden_order_events" WHERE "geo" = 'local') AS top WHERE (SELECT COUNT(*) FROM (SELECT 1 FROM "golden_order_events" WHERE "geo" = 'local'
	AND aggregate_id = ANY($1::text[]) AND aggregate_seq = ANY($2::bigint[])
	AND aggregate_seq = ($3::bigint[])[pg_catalog.array_position($4::text[], aggregate_id)]
	AND event_id = ($5::text[])[pg_catalog.array_position($6::text[], aggregate_id)]) AS held) = $7),
log AS (INSERT INTO "golden_order_events" (aggregate_id, aggregate_seq, geo, event_id, occurred_at, type_id, data, tenant_id, seq)
	SELECT aggregate_id, aggregate_seq, geo, event_id, occurred_at, type_id, data, tenant_id, pos.top + n FROM pos, unnest($8::TEXT[], $9::BIGINT[], $10::TEXT[], $11::TEXT[], $12::TEXT[], $13::BIGINT[], $14::TEXT[], $15::TEXT[]) WITH ORDINALITY AS e(aggregate_id, aggregate_seq, geo, event_id, occurred_at, type_id, data, tenant_id, n)),
state AS (INSERT INTO "golden_order" ("id", "customer", "total", "state", "secret", "tenant_id", "geo", "aggregate_seq") SELECT s.* FROM pos, unnest($16::TEXT[], $17::TEXT[], $18::BIGINT[], $19::TEXT[], $20::TEXT[], $21::TEXT[], $22::TEXT[], $23::BIGINT[]) AS s ON CONFLICT ("id", "geo") DO UPDATE SET "customer" = excluded."customer", "total" = excluded."total", "state" = excluded."state", "secret" = excluded."secret", "tenant_id" = excluded."tenant_id", "geo" = excluded."geo", "aggregate_seq" = excluded."aggregate_seq" WHERE "golden_order"."aggregate_seq" < excluded."aggregate_seq" AND "golden_order".tenant_id = excluded.tenant_id)
SELECT top FROM pos;
-- args: ["00000000-0000-7000-8000-000000000021", "00000000-0000-7000-8000-000000000031"], [2, 5], [2, 5], ["00000000-0000-7000-8000-000000000021", "00000000-0000-7000-8000-000000000031"], ["00000000-0000-7000-8000-000000000023", "00000000-0000-7000-8000-000000000033"], ["00000000-0000-7000-8000-000000000021", "00000000-0000-7000-8000-000000000031"], 2, ["00000000-0000-7000-8000-000000000021", "00000000-0000-7000-8000-000000000031", "00000000-0000-7000-8000-000000000041"], [3, 6, 1], ["local", "local", "local"], ["00000000-0000-7000-8000-000000000022", "00000000-0000-7000-8000-000000000032", "00000000-0000-7000-8000-000000000042"], ["2001-02-03T04:05:06.700000000Z", "2001-02-03T04:05:06.700000000Z", "2001-02-03T04:05:06.700000000Z"], [1, 1, 1], ["{}", "{}", "{}"], ["00000000-0000-7000-8000-0000000000a1", "00000000-0000-7000-8000-0000000000a1", "00000000-0000-7000-8000-0000000000a1"], ["00000000-0000-7000-8000-000000000021", "00000000-0000-7000-8000-000000000031", "00000000-0000-7000-8000-000000000041"], ["00000000-0000-7000-8000-000000000002", "00000000-0000-7000-8000-000000000002", "00000000-0000-7000-8000-000000000002"], [12, 12, 12], ["placed", "placed", "placed"], ["", "", ""], ["00000000-0000-7000-8000-0000000000a1", "00000000-0000-7000-8000-0000000000a1", "00000000-0000-7000-8000-0000000000a1"], ["local", "local", "local"], [3, 6, 1]

COMMIT;
