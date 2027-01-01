CREATE TABLE "golden_project" (
  "id" TEXT PRIMARY KEY,
  "title" TEXT NOT NULL,
  "status" TEXT NOT NULL DEFAULT 'draft' CHECK ("status" IN ('draft', 'published')),
  "owner" TEXT NOT NULL,
  "reviewer" TEXT,
  "labels" JSONB NOT NULL,
  "note" TEXT,
  "count" BIGINT NOT NULL DEFAULT '1',
  "score" DOUBLE PRECISION NOT NULL,
  "active" BIGINT NOT NULL,
  "payload" BYTEA NOT NULL,
  "version" BIGINT NOT NULL,
  "created_at" TEXT NOT NULL,
  "updated_at" TEXT NOT NULL,
  tenant_id TEXT NOT NULL REFERENCES ormpp_tenants (tenant_id),
  geo TEXT NOT NULL DEFAULT 'local',
  FOREIGN KEY ("owner") REFERENCES "golden_user" ("id") ON DELETE CASCADE,
  FOREIGN KEY ("reviewer") REFERENCES "golden_user" ("id") ON DELETE SET NULL
);

CREATE UNIQUE INDEX "ux_golden_project_owner_title" ON "golden_project" ("tenant_id", "owner", "title");

CREATE INDEX "ix_golden_project_owner" ON "golden_project" ("owner");

CREATE INDEX "ix_golden_project_reviewer" ON "golden_project" ("reviewer");

CREATE INDEX "ix_golden_project_status_created_at" ON "golden_project" ("tenant_id", "status", "created_at");
