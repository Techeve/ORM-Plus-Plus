PRAGMA foreign_keys=OFF;

PRAGMA legacy_alter_table=ON;

BEGIN;

SELECT sql FROM sqlite_master WHERE type = 'table' AND name = ?;
-- args: "golden_project"

SELECT sql FROM sqlite_master
		WHERE tbl_name = ? AND type IN ('index', 'trigger') AND sql IS NOT NULL;
-- args: "golden_project"

SELECT COUNT(*) FROM pragma_foreign_key_check;

DROP TABLE IF EXISTS "golden_project_ormppneu";

CREATE TABLE "golden_project_ormppneu" (
  "id" TEXT NOT NULL,
  "status" TEXT NOT NULL CHECK ("status" IN ('draft', 'published')),
  "note" TEXT,
  PRIMARY KEY ("id")
);

INSERT INTO "golden_project_ormppneu" SELECT * FROM "golden_project";

DROP TABLE "golden_project";

ALTER TABLE "golden_project_ormppneu" RENAME TO "golden_project";

CREATE INDEX "ix_golden_project_status" ON "golden_project" ("status");

SELECT COUNT(*) FROM pragma_foreign_key_check;

COMMIT;

PRAGMA foreign_keys=ON;

PRAGMA legacy_alter_table=OFF;
