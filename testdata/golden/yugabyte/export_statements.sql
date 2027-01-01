SELECT relname, oid::bigint FROM pg_class WHERE relkind IN ('r', 'p')
		AND relnamespace = pg_catalog.current_schema()::pg_catalog.regnamespace::pg_catalog.oid;

BEGIN;

SET TRANSACTION ISOLATION LEVEL SERIALIZABLE READ ONLY DEFERRABLE;

SELECT 1 FROM "golden_ledger" WHERE "id" = $1;
-- args: "<id>"

SELECT 1 FROM "golden_order" WHERE "id" = $1;
-- args: "<id>"

SELECT 1 FROM "golden_order_events" WHERE "aggregate_id" = $1;
-- args: "<id>"

SELECT 1 FROM "golden_order_events_archive" WHERE "aggregate_id" = $1;
-- args: "<id>"

SELECT 1 FROM "golden_order_snapshots" WHERE "aggregate_id" = $1;
-- args: "<id>"

SELECT 1 FROM "golden_place" WHERE "id" = $1;
-- args: "<id>"

SELECT 1 FROM "golden_project" WHERE "id" = $1;
-- args: "<id>"

SELECT 1 FROM "golden_secret" WHERE "id" = $1;
-- args: "<id>"

SELECT 1 FROM "golden_user" WHERE "id" = $1;
-- args: "<id>"

SELECT t.tenant_id, t.name,
		CASE WHEN i.tenant_id IS NULL THEN t.status ELSE 'importing' END, t.created_at
	FROM ormpp_tenants t LEFT JOIN ormpp_tenant_imports i ON i.tenant_id = t.tenant_id WHERE t.tenant_id = $1;
-- args: "00000000-0000-7000-8000-0000000000a1"

SELECT "id", "email", "name" FROM "golden_user" WHERE tenant_id = $1 ORDER BY "id";
-- args: "00000000-0000-7000-8000-0000000000a1"

SELECT "id", "title", "status", "owner", "reviewer", "labels", "note", "count", "score", "active", "payload", "version", "created_at", "updated_at" FROM "golden_project" WHERE tenant_id = $1 ORDER BY "id";
-- args: "00000000-0000-7000-8000-0000000000a1"

SELECT "id", "token", "memo" FROM "golden_secret" WHERE tenant_id = $1 ORDER BY "id";
-- args: "00000000-0000-7000-8000-0000000000a1"

SELECT "id", "label", "amount", "rate", "open", "booked", "raw", "tags", "parent", "row_mac" FROM "golden_ledger" WHERE tenant_id = $1 ORDER BY "id";
-- args: "00000000-0000-7000-8000-0000000000a1"

SELECT "id", "name" FROM "golden_place" WHERE tenant_id = $1 ORDER BY "id";
-- args: "00000000-0000-7000-8000-0000000000a1"

SELECT "customer", "total", "state", "secret", "id", "aggregate_seq" FROM "golden_order" WHERE tenant_id = $1 ORDER BY "id";
-- args: "00000000-0000-7000-8000-0000000000a1"

SELECT "aggregate_id", "aggregate_seq", "geo", "seq", "event_id", "occurred_at", "type_id", "data", "tenant_id" FROM (SELECT "aggregate_id", "aggregate_seq", "geo", "seq", "event_id", "occurred_at", "type_id", "data", "tenant_id" FROM "golden_order_events" UNION ALL SELECT "aggregate_id", "aggregate_seq", "geo", "seq", "event_id", "occurred_at", "type_id", "data", "tenant_id" FROM "golden_order_events_archive") AS ev WHERE tenant_id = $1 ORDER BY aggregate_id, aggregate_seq;
-- args: "00000000-0000-7000-8000-0000000000a1"

SELECT aggregate_id, aggregate_seq, taken_at, state FROM "golden_order_snapshots"
		WHERE tenant_id = $1 ORDER BY aggregate_id, aggregate_seq;
-- args: "00000000-0000-7000-8000-0000000000a1"

SELECT relname, oid::bigint FROM pg_class WHERE relkind IN ('r', 'p')
		AND relnamespace = pg_catalog.current_schema()::pg_catalog.regnamespace::pg_catalog.oid;

ROLLBACK;
