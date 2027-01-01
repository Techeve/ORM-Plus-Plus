BEGIN;

SELECT sql FROM sqlite_master WHERE type = 'trigger' AND name = ?;
-- args: "ormpp_dw_golden_memo_ins"

DROP TRIGGER "ormpp_dw_golden_memo_ins";

CREATE TRIGGER "ormpp_dw_golden_memo_ins" AFTER INSERT ON "golden_memo" BEGIN
			INSERT INTO ormpp_dualwrite_queue (tbl, pk, op, tenant_id, geo, changed_at)
			VALUES ('golden_memo', NEW."id", 'insert', NEW.tenant_id, NEW.geo, strftime('%Y-%m-%dT%H:%M:%fZ','now'));
		END;

SELECT sql FROM sqlite_master WHERE type = 'trigger' AND name = ?;
-- args: "ormpp_dw_golden_memo_upd"

DROP TRIGGER "ormpp_dw_golden_memo_upd";

CREATE TRIGGER "ormpp_dw_golden_memo_upd" AFTER UPDATE ON "golden_memo" BEGIN
			INSERT INTO ormpp_dualwrite_queue (tbl, pk, op, tenant_id, geo, changed_at)
			VALUES ('golden_memo', NEW."id", 'update', OLD.tenant_id, OLD.geo, strftime('%Y-%m-%dT%H:%M:%fZ','now'));
		END;

SELECT sql FROM sqlite_master WHERE type = 'trigger' AND name = ?;
-- args: "ormpp_dw_golden_memo_del"

DROP TRIGGER "ormpp_dw_golden_memo_del";

CREATE TRIGGER "ormpp_dw_golden_memo_del" AFTER DELETE ON "golden_memo" BEGIN
			INSERT INTO ormpp_dualwrite_queue (tbl, pk, op, tenant_id, geo, changed_at)
			VALUES ('golden_memo', OLD."id", 'delete', OLD.tenant_id, OLD.geo, strftime('%Y-%m-%dT%H:%M:%fZ','now'));
		END;

COMMIT;
