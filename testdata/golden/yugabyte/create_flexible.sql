CREATE TABLE "golden_place" (
  "id" TEXT PRIMARY KEY,
  "name" TEXT NOT NULL,
  tenant_id TEXT NOT NULL REFERENCES ormpp_tenants (tenant_id),
  geo TEXT NOT NULL DEFAULT 'local',
  geo_replicas TEXT NOT NULL DEFAULT '[]'
);

CREATE INDEX "ix_golden_place_name" ON "golden_place" ("tenant_id", "name");
