-- golden_user
CREATE UNIQUE INDEX "ux_golden_user_email" ON "golden_user" ("tenant_id", "email", "geo");

CREATE INDEX "ix_golden_user_name" ON "golden_user" ("tenant_id", "name");

CREATE INDEX "px_golden_user_name" ON "golden_user" ("tenant_id", lower("name" COLLATE "C") ASC);

-- golden_project
CREATE UNIQUE INDEX "ux_golden_project_owner_title" ON "golden_project" ("tenant_id", "owner", "title", "geo");

CREATE INDEX "ix_golden_project_owner" ON "golden_project" ("owner");

CREATE INDEX "ix_golden_project_reviewer" ON "golden_project" ("reviewer");

CREATE INDEX "ix_golden_project_status_created_at" ON "golden_project" ("tenant_id", "status", "created_at");

-- golden_secret
CREATE INDEX "ix_golden_secret_token_lookup" ON "golden_secret" ("tenant_id", "token_lookup");

-- golden_ledger
CREATE UNIQUE INDEX "ux_golden_ledger_label" ON "golden_ledger" ("tenant_id", "label", "geo");

CREATE INDEX "ix_golden_ledger_parent" ON "golden_ledger" ("parent");

-- golden_setting
CREATE UNIQUE INDEX "ux_golden_setting_name" ON "golden_setting" ("name", "geo");

-- golden_place
CREATE INDEX "ix_golden_place_name" ON "golden_place" ("tenant_id", "name");

-- golden_order
CREATE INDEX "ix_golden_order_customer" ON "golden_order" ("tenant_id", "customer");

CREATE UNIQUE INDEX "ux_golden_order_events_geo_seq" ON "golden_order_events" ("geo", "seq");

CREATE INDEX "ix_golden_order_events_archive_geo_seq" ON "golden_order_events_archive" ("geo", "seq");
