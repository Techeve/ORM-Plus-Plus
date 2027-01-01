SELECT m.name, m.tbl_name, l."unique", 1, 0, 1, l.partial,
			CASE WHEN x.coll = 'NOCASE' THEN '' ELSE COALESCE(x.name, '') END
		FROM sqlite_master m
		JOIN pragma_index_list(m.tbl_name) l ON l.name = m.name
		JOIN pragma_index_xinfo(m.name) x
		WHERE m.type = 'index' AND m.sql IS NOT NULL AND x."key" = 1
		ORDER BY m.name, x.seqno;

CREATE INDEX IF NOT EXISTS ormpp_dualwrite_failed ON ormpp_dualwrite_queue (tbl, pk) WHERE attempts > 0;

-- mit Tenant
BEGIN;

SELECT sql FROM sqlite_master WHERE type = 'trigger' AND name = ?;
-- args: "ormpp_dw_golden_memo_ins"

CREATE TRIGGER "ormpp_dw_golden_memo_ins" AFTER INSERT ON "golden_memo" BEGIN
			INSERT INTO ormpp_dualwrite_queue (tbl, pk, op, tenant_id, geo, changed_at)
			VALUES ('golden_memo', NEW."id", 'insert', NEW.tenant_id, NEW.geo, strftime('%Y-%m-%dT%H:%M:%fZ','now'));
		END;

SELECT sql FROM sqlite_master WHERE type = 'trigger' AND name = ?;
-- args: "ormpp_dw_golden_memo_upd"

CREATE TRIGGER "ormpp_dw_golden_memo_upd" AFTER UPDATE ON "golden_memo" BEGIN
			INSERT INTO ormpp_dualwrite_queue (tbl, pk, op, tenant_id, geo, changed_at)
			VALUES ('golden_memo', NEW."id", 'update', OLD.tenant_id, OLD.geo, strftime('%Y-%m-%dT%H:%M:%fZ','now'));
		END;

SELECT sql FROM sqlite_master WHERE type = 'trigger' AND name = ?;
-- args: "ormpp_dw_golden_memo_del"

CREATE TRIGGER "ormpp_dw_golden_memo_del" AFTER DELETE ON "golden_memo" BEGIN
			INSERT INTO ormpp_dualwrite_queue (tbl, pk, op, tenant_id, geo, changed_at)
			VALUES ('golden_memo', OLD."id", 'delete', OLD.tenant_id, OLD.geo, strftime('%Y-%m-%dT%H:%M:%fZ','now'));
		END;

COMMIT;

-- ohne Tenant
BEGIN;

SELECT sql FROM sqlite_master WHERE type = 'trigger' AND name = ?;
-- args: "ormpp_dw_golden_setting_ins"

CREATE TRIGGER "ormpp_dw_golden_setting_ins" AFTER INSERT ON "golden_setting" BEGIN
			INSERT INTO ormpp_dualwrite_queue (tbl, pk, op, tenant_id, geo, changed_at)
			VALUES ('golden_setting', NEW."id", 'insert', '', NEW.geo, strftime('%Y-%m-%dT%H:%M:%fZ','now'));
		END;

SELECT sql FROM sqlite_master WHERE type = 'trigger' AND name = ?;
-- args: "ormpp_dw_golden_setting_upd"

CREATE TRIGGER "ormpp_dw_golden_setting_upd" AFTER UPDATE ON "golden_setting" BEGIN
			INSERT INTO ormpp_dualwrite_queue (tbl, pk, op, tenant_id, geo, changed_at)
			VALUES ('golden_setting', NEW."id", 'update', '', OLD.geo, strftime('%Y-%m-%dT%H:%M:%fZ','now'));
		END;

SELECT sql FROM sqlite_master WHERE type = 'trigger' AND name = ?;
-- args: "ormpp_dw_golden_setting_del"

CREATE TRIGGER "ormpp_dw_golden_setting_del" AFTER DELETE ON "golden_setting" BEGIN
			INSERT INTO ormpp_dualwrite_queue (tbl, pk, op, tenant_id, geo, changed_at)
			VALUES ('golden_setting', OLD."id", 'delete', '', OLD.geo, strftime('%Y-%m-%dT%H:%M:%fZ','now'));
		END;

COMMIT;
