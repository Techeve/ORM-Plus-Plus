CREATE TABLE "golden_secret" (
  "id" TEXT PRIMARY KEY,
  "token" BYTEA NOT NULL,
  "memo" BYTEA NOT NULL,
  "token_lookup" BYTEA,
  tenant_id TEXT NOT NULL REFERENCES ormpp_tenants (tenant_id),
  geo TEXT NOT NULL DEFAULT 'local'
);

CREATE INDEX "ix_golden_secret_token_lookup" ON "golden_secret" ("tenant_id", "token_lookup");
