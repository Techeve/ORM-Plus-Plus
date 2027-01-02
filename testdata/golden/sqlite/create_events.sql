CREATE TABLE "golden_order" (
  "id" TEXT PRIMARY KEY,
  "customer" TEXT,
  "total" INTEGER,
  "state" TEXT,
  "secret" TEXT,
  tenant_id TEXT NOT NULL REFERENCES ormpp_tenants (tenant_id),
  geo TEXT NOT NULL DEFAULT 'local',
  "aggregate_seq" INTEGER NOT NULL DEFAULT 0
);

CREATE INDEX "ix_golden_order_customer" ON "golden_order" ("tenant_id", "customer");

CREATE TABLE "golden_order_events" (
  "aggregate_id" TEXT NOT NULL,
  "aggregate_seq" INTEGER NOT NULL,
  "tenant_id" TEXT NOT NULL,
  "geo" TEXT NOT NULL,
  "seq" INTEGER NOT NULL,
  "event_id" TEXT NOT NULL,
  "occurred_at" TEXT NOT NULL,
  "type_id" INTEGER NOT NULL,
  "data" TEXT NOT NULL,
  PRIMARY KEY ("aggregate_id", "aggregate_seq")
);

CREATE UNIQUE INDEX "ux_golden_order_events_geo_seq" ON "golden_order_events" ("geo", "seq");

CREATE TABLE "golden_order_events_archive" (
  "aggregate_id" TEXT NOT NULL,
  "aggregate_seq" INTEGER NOT NULL,
  "tenant_id" TEXT NOT NULL,
  "geo" TEXT NOT NULL,
  "seq" INTEGER NOT NULL,
  "event_id" TEXT NOT NULL,
  "occurred_at" TEXT NOT NULL,
  "type_id" INTEGER NOT NULL,
  "data" TEXT NOT NULL,
  PRIMARY KEY ("aggregate_id", "aggregate_seq")
);

CREATE INDEX "ix_golden_order_events_archive_geo_seq" ON "golden_order_events_archive" ("geo", "seq");

CREATE TABLE "golden_order_snapshots" (
  "aggregate_id" TEXT NOT NULL,
  "aggregate_seq" INTEGER NOT NULL,
  "tenant_id" TEXT NOT NULL,
  "geo" TEXT NOT NULL DEFAULT 'local',
  "taken_at" TEXT NOT NULL,
  "state" BLOB NOT NULL,
  PRIMARY KEY ("aggregate_id", "aggregate_seq")
);
