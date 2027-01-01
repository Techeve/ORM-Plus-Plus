CREATE TABLE "golden_order" (
  "id" TEXT NOT NULL,
  "customer" TEXT,
  "total" BIGINT,
  "state" TEXT,
  "secret" TEXT,
  tenant_id TEXT NOT NULL REFERENCES ormpp_tenants (tenant_id),
  geo TEXT NOT NULL DEFAULT 'local',
  "aggregate_seq" BIGINT NOT NULL DEFAULT 0,
  PRIMARY KEY ("id", "geo")
) PARTITION BY LIST ("geo");

CREATE INDEX "ix_golden_order_customer" ON "golden_order" ("tenant_id", "customer");

CREATE TABLE IF NOT EXISTS "golden_order_geo_default" PARTITION OF "golden_order" DEFAULT;

SET LOCAL default_tablespace = 'eu_space'; CREATE TABLE IF NOT EXISTS "golden_order_geo_eu" PARTITION OF "golden_order" FOR VALUES IN ('eu') WITH (COLOCATION = false) TABLESPACE "eu_space";

SET LOCAL default_tablespace = 'us_space'; CREATE TABLE IF NOT EXISTS "golden_order_geo_us" PARTITION OF "golden_order" FOR VALUES IN ('us') WITH (COLOCATION = false) TABLESPACE "us_space";

CREATE TABLE "golden_order_events" (
  "aggregate_id" TEXT NOT NULL,
  "aggregate_seq" BIGINT NOT NULL,
  "tenant_id" TEXT NOT NULL,
  "geo" TEXT NOT NULL,
  "seq" BIGINT NOT NULL,
  "event_id" TEXT NOT NULL,
  "occurred_at" TEXT NOT NULL,
  "type_id" BIGINT NOT NULL,
  "data" TEXT NOT NULL,
  PRIMARY KEY ("aggregate_id", "aggregate_seq", "geo")
) PARTITION BY LIST ("geo");

CREATE UNIQUE INDEX "ux_golden_order_events_geo_seq" ON "golden_order_events" ("geo", "seq");

CREATE TABLE IF NOT EXISTS "golden_order_events_geo_default" PARTITION OF "golden_order_events" DEFAULT;

SET LOCAL default_tablespace = 'eu_space'; CREATE TABLE IF NOT EXISTS "golden_order_events_geo_eu" PARTITION OF "golden_order_events" FOR VALUES IN ('eu') WITH (COLOCATION = false) TABLESPACE "eu_space";

SET LOCAL default_tablespace = 'us_space'; CREATE TABLE IF NOT EXISTS "golden_order_events_geo_us" PARTITION OF "golden_order_events" FOR VALUES IN ('us') WITH (COLOCATION = false) TABLESPACE "us_space";

CREATE TABLE "golden_order_events_archive" (
  "aggregate_id" TEXT NOT NULL,
  "aggregate_seq" BIGINT NOT NULL,
  "tenant_id" TEXT NOT NULL,
  "geo" TEXT NOT NULL,
  "seq" BIGINT NOT NULL,
  "event_id" TEXT NOT NULL,
  "occurred_at" TEXT NOT NULL,
  "type_id" BIGINT NOT NULL,
  "data" TEXT NOT NULL,
  PRIMARY KEY ("aggregate_id", "aggregate_seq", "geo")
) PARTITION BY LIST ("geo");

CREATE INDEX "ix_golden_order_events_archive_geo_seq" ON "golden_order_events_archive" ("geo", "seq");

CREATE TABLE IF NOT EXISTS "golden_order_events_archive_geo_default" PARTITION OF "golden_order_events_archive" DEFAULT;

SET LOCAL default_tablespace = 'eu_space'; CREATE TABLE IF NOT EXISTS "golden_order_events_archive_geo_eu" PARTITION OF "golden_order_events_archive" FOR VALUES IN ('eu') WITH (COLOCATION = false) TABLESPACE "eu_space";

SET LOCAL default_tablespace = 'us_space'; CREATE TABLE IF NOT EXISTS "golden_order_events_archive_geo_us" PARTITION OF "golden_order_events_archive" FOR VALUES IN ('us') WITH (COLOCATION = false) TABLESPACE "us_space";

CREATE TABLE "golden_order_snapshots" (
  "aggregate_id" TEXT NOT NULL,
  "aggregate_seq" BIGINT NOT NULL,
  "tenant_id" TEXT NOT NULL,
  "geo" TEXT NOT NULL DEFAULT 'local',
  "taken_at" TEXT NOT NULL,
  "state" BYTEA NOT NULL,
  PRIMARY KEY ("aggregate_id", "aggregate_seq", "geo")
) PARTITION BY LIST ("geo");

CREATE TABLE IF NOT EXISTS "golden_order_snapshots_geo_default" PARTITION OF "golden_order_snapshots" DEFAULT;

SET LOCAL default_tablespace = 'eu_space'; CREATE TABLE IF NOT EXISTS "golden_order_snapshots_geo_eu" PARTITION OF "golden_order_snapshots" FOR VALUES IN ('eu') WITH (COLOCATION = false) TABLESPACE "eu_space";

SET LOCAL default_tablespace = 'us_space'; CREATE TABLE IF NOT EXISTS "golden_order_snapshots_geo_us" PARTITION OF "golden_order_snapshots" FOR VALUES IN ('us') WITH (COLOCATION = false) TABLESPACE "us_space";
