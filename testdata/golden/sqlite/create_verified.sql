CREATE TABLE "golden_ledger" (
  "id" TEXT PRIMARY KEY,
  "label" TEXT NOT NULL,
  "amount" INTEGER NOT NULL,
  "rate" REAL NOT NULL,
  "open" INTEGER NOT NULL,
  "booked" TEXT NOT NULL,
  "raw" BLOB NOT NULL,
  "tags" TEXT NOT NULL,
  "parent" TEXT,
  "row_mac" BLOB,
  tenant_id TEXT NOT NULL REFERENCES ormpp_tenants (tenant_id),
  geo TEXT NOT NULL DEFAULT 'local',
  FOREIGN KEY ("parent") REFERENCES "golden_ledger" ("id") ON DELETE RESTRICT
);

CREATE UNIQUE INDEX "ux_golden_ledger_label" ON "golden_ledger" ("tenant_id", "label");

CREATE INDEX "ix_golden_ledger_parent" ON "golden_ledger" ("parent");
