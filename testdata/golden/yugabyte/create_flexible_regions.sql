CREATE TABLE "golden_place" (
  "id" TEXT NOT NULL,
  "name" TEXT NOT NULL,
  tenant_id TEXT NOT NULL REFERENCES ormpp_tenants (tenant_id),
  geo TEXT NOT NULL DEFAULT 'local',
  geo_replicas TEXT NOT NULL DEFAULT '[]',
  PRIMARY KEY ("id", "geo")
) PARTITION BY LIST ("geo");

CREATE INDEX "ix_golden_place_name" ON "golden_place" ("tenant_id", "name");

CREATE TABLE IF NOT EXISTS "golden_place_geo_default" PARTITION OF "golden_place" DEFAULT;

SET LOCAL default_tablespace = 'eu_space'; CREATE TABLE IF NOT EXISTS "golden_place_geo_eu" PARTITION OF "golden_place" FOR VALUES IN ('eu') WITH (COLOCATION = false) TABLESPACE "eu_space";

SET LOCAL default_tablespace = 'us_space'; CREATE TABLE IF NOT EXISTS "golden_place_geo_us" PARTITION OF "golden_place" FOR VALUES IN ('us') WITH (COLOCATION = false) TABLESPACE "us_space";
