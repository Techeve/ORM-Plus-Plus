CREATE TABLE "golden_user" (
  "id" TEXT NOT NULL,
  "email" TEXT NOT NULL,
  "name" TEXT NOT NULL,
  tenant_id TEXT NOT NULL REFERENCES ormpp_tenants (tenant_id),
  geo TEXT NOT NULL DEFAULT 'local',
  PRIMARY KEY ("id", "geo")
) PARTITION BY LIST ("geo");

CREATE UNIQUE INDEX "ux_golden_user_email" ON "golden_user" ("tenant_id", "email", "geo");

CREATE INDEX "ix_golden_user_name" ON "golden_user" ("tenant_id", "name");

CREATE INDEX "px_golden_user_name" ON "golden_user" ("tenant_id", lower("name" COLLATE "C") ASC);

CREATE TABLE IF NOT EXISTS "golden_user_geo_default" PARTITION OF "golden_user" DEFAULT;

SET LOCAL default_tablespace = 'eu_space'; CREATE TABLE IF NOT EXISTS "golden_user_geo_eu" PARTITION OF "golden_user" FOR VALUES IN ('eu') WITH (COLOCATION = false) TABLESPACE "eu_space";

SET LOCAL default_tablespace = 'us_space'; CREATE TABLE IF NOT EXISTS "golden_user_geo_us" PARTITION OF "golden_user" FOR VALUES IN ('us') WITH (COLOCATION = false) TABLESPACE "us_space";
