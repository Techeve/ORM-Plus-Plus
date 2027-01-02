CREATE TABLE "golden_setting" (
  "id" TEXT PRIMARY KEY,
  "name" TEXT NOT NULL,
  "value" TEXT NOT NULL,
  geo TEXT NOT NULL DEFAULT 'local'
);

CREATE UNIQUE INDEX "ux_golden_setting_name" ON "golden_setting" ("name");
