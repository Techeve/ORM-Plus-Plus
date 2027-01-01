CREATE TABLE "golden_user" (
  "id" TEXT PRIMARY KEY,
  "email" TEXT NOT NULL,
  "name" TEXT NOT NULL,
  tenant_id TEXT NOT NULL REFERENCES ormpp_tenants (tenant_id),
  geo TEXT NOT NULL DEFAULT 'local'
);

CREATE UNIQUE INDEX "ux_golden_user_email" ON "golden_user" ("tenant_id", "email");

CREATE INDEX "ix_golden_user_name" ON "golden_user" ("tenant_id", "name");

CREATE INDEX "px_golden_user_name" ON "golden_user" ("tenant_id", lower("name" COLLATE "C") ASC);
