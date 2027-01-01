-- golden_role
CREATE INDEX "ix_golden_role_name_kind" ON "golden_role" ("tenant_id", "name_kind");

-- golden_role_name
CREATE INDEX "ix_golden_role_name_kind@golden_role_name_a8aaf74a" ON "golden_role_name" ("tenant_id", "kind");

-- golden_long_names
CREATE UNIQUE INDEX "ux_golden_long_names_responsible_department_identifier_for_esca" ON "golden_long_names" ("tenant_id", "responsible_department_identifier_for_escalation_backup");

CREATE INDEX "ix_golden_long_names_responsible_department_identifier_for_esca" ON "golden_long_names" ("tenant_id", "responsible_department_identifier_for_escalation_primary");

CREATE INDEX "ix_golden_long_names_responsible_department_identifier_4987fdd6" ON "golden_long_names" ("tenant_id", "responsible_department_identifier_for_escalation_spare");

CREATE INDEX "px_golden_long_names_responsible_department_identifier_for_esca" ON "golden_long_names" ("tenant_id", lower("responsible_department_identifier_for_escalation_primary" COLLATE "C") ASC);
