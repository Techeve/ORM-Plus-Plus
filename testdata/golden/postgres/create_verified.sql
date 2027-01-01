CREATE TABLE "golden_ledger" (
  "id" TEXT PRIMARY KEY,
  "label" TEXT NOT NULL,
  "amount" BIGINT NOT NULL,
  "rate" DOUBLE PRECISION NOT NULL,
  "open" BIGINT NOT NULL,
  "booked" TEXT NOT NULL,
  "raw" BYTEA NOT NULL,
  "tags" JSONB NOT NULL,
  "parent" TEXT,
  "row_mac" BYTEA,
  tenant_id TEXT NOT NULL REFERENCES ormpp_tenants (tenant_id),
  geo TEXT NOT NULL DEFAULT 'local',
  FOREIGN KEY ("parent") REFERENCES "golden_ledger" ("id") ON DELETE RESTRICT
);

CREATE UNIQUE INDEX "ux_golden_ledger_label" ON "golden_ledger" ("tenant_id", "label");

CREATE INDEX "ix_golden_ledger_parent" ON "golden_ledger" ("parent");
