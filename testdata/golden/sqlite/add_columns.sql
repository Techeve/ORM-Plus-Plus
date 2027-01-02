PRAGMA table_info("golden_user");

ALTER TABLE "golden_user" ADD COLUMN "email" TEXT NOT NULL DEFAULT '';

ALTER TABLE "golden_user" ADD COLUMN "name" TEXT NOT NULL DEFAULT '';

PRAGMA table_info("golden_project");

ALTER TABLE "golden_project" ADD COLUMN "title" TEXT NOT NULL DEFAULT '';

ALTER TABLE "golden_project" ADD COLUMN "status" TEXT NOT NULL DEFAULT 'draft' CHECK ("status" IN ('draft', 'published'));

ALTER TABLE "golden_project" ADD COLUMN "owner" TEXT NOT NULL DEFAULT '00000000-0000-0000-0000-000000000000';

ALTER TABLE "golden_project" ADD COLUMN "reviewer" TEXT;

ALTER TABLE "golden_project" ADD COLUMN "labels" TEXT NOT NULL DEFAULT 'null';

ALTER TABLE "golden_project" ADD COLUMN "note" TEXT;

ALTER TABLE "golden_project" ADD COLUMN "count" INTEGER NOT NULL DEFAULT '1';

ALTER TABLE "golden_project" ADD COLUMN "score" REAL NOT NULL DEFAULT 0;

ALTER TABLE "golden_project" ADD COLUMN "active" INTEGER NOT NULL DEFAULT 0;

ALTER TABLE "golden_project" ADD COLUMN "payload" BLOB NOT NULL DEFAULT x'';

ALTER TABLE "golden_project" ADD COLUMN "version" INTEGER NOT NULL DEFAULT 0;

ALTER TABLE "golden_project" ADD COLUMN "created_at" TEXT NOT NULL DEFAULT '0001-01-01T00:00:00.000000000Z';

ALTER TABLE "golden_project" ADD COLUMN "updated_at" TEXT NOT NULL DEFAULT '0001-01-01T00:00:00.000000000Z';

PRAGMA table_info("golden_secret");

DELETE FROM ormpp_migration_progress WHERE version = 0 AND step = ?;
-- args: "filled-only:golden_secret.token"

DELETE FROM ormpp_migration_progress WHERE version = 0 AND step = ?;
-- args: "fill-empty:golden_secret"

ALTER TABLE "golden_secret" ADD COLUMN "token" BLOB NOT NULL DEFAULT x'';

DELETE FROM ormpp_migration_progress WHERE version = 0 AND step = ?;
-- args: "filled-only:golden_secret.memo"

DELETE FROM ormpp_migration_progress WHERE version = 0 AND step = ?;
-- args: "fill-empty:golden_secret"

ALTER TABLE "golden_secret" ADD COLUMN "memo" BLOB NOT NULL DEFAULT x'';

DELETE FROM ormpp_migration_progress WHERE version = 0 AND step = ?;
-- args: "lookup-fill:golden_secret"

ALTER TABLE "golden_secret" ADD COLUMN "token_lookup" BLOB;

PRAGMA table_info("golden_ledger");

ALTER TABLE "golden_ledger" ADD COLUMN "label" TEXT NOT NULL DEFAULT '';

ALTER TABLE "golden_ledger" ADD COLUMN "amount" INTEGER NOT NULL DEFAULT 0;

ALTER TABLE "golden_ledger" ADD COLUMN "rate" REAL NOT NULL DEFAULT 0;

ALTER TABLE "golden_ledger" ADD COLUMN "open" INTEGER NOT NULL DEFAULT 0;

ALTER TABLE "golden_ledger" ADD COLUMN "booked" TEXT NOT NULL DEFAULT '0001-01-01T00:00:00.000000000Z';

ALTER TABLE "golden_ledger" ADD COLUMN "raw" BLOB NOT NULL DEFAULT x'';

ALTER TABLE "golden_ledger" ADD COLUMN "tags" TEXT NOT NULL DEFAULT 'null';

ALTER TABLE "golden_ledger" ADD COLUMN "parent" TEXT;

ALTER TABLE "golden_ledger" ADD COLUMN "row_mac" BLOB;

PRAGMA table_info("golden_setting");

ALTER TABLE "golden_setting" ADD COLUMN "name" TEXT NOT NULL DEFAULT '';

ALTER TABLE "golden_setting" ADD COLUMN "value" TEXT NOT NULL DEFAULT '';

PRAGMA table_info("golden_place");

ALTER TABLE "golden_place" ADD COLUMN "name" TEXT NOT NULL DEFAULT '';

ALTER TABLE "golden_place" ADD COLUMN geo_replicas TEXT NOT NULL DEFAULT '[]';

SELECT schema_version, target_version, phase, models_checksum FROM ormpp_schema_state WHERE id = 1;

SELECT sql FROM sqlite_master WHERE type = 'table' AND name = ?;
-- args: "golden_user"

SELECT sql FROM sqlite_master WHERE type = 'table' AND name = ?;
-- args: "golden_project"

SELECT sql FROM sqlite_master WHERE type = 'table' AND name = ?;
-- args: "golden_secret"

SELECT sql FROM sqlite_master WHERE type = 'table' AND name = ?;
-- args: "golden_ledger"

SELECT sql FROM sqlite_master WHERE type = 'table' AND name = ?;
-- args: "golden_setting"

SELECT sql FROM sqlite_master WHERE type = 'table' AND name = ?;
-- args: "golden_place"
