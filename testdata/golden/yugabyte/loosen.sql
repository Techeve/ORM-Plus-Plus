ALTER TABLE "golden_project" ALTER COLUMN "note" DROP NOT NULL;

ALTER TABLE "golden_project" ALTER COLUMN "status" DROP NOT NULL;

ALTER TABLE "golden_project" ADD CHECK ("status" IN ('draft', 'it''s', 'published'));

ALTER TABLE "golden_project" DROP CONSTRAINT IF EXISTS "golden_project_status_check";
