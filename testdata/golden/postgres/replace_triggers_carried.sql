SELECT COUNT(*) FROM pg_trigger t
		JOIN pg_class c ON c.oid = t.tgrelid JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = pg_catalog.current_schema() AND c.relname = $1 AND t.tgname = $2;
-- args: "golden_memo", "ormpp_dw_golden_memo_t"

SELECT COUNT(*) FROM pg_trigger t
		JOIN pg_class c ON c.oid = t.tgrelid JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = pg_catalog.current_schema() AND c.relname = $1 AND t.tgname = $2;
-- args: "golden_memo_ormppneu", "ormpp_dw_golden_memo_t"

CREATE TRIGGER "ormpp_dw_golden_memo_t" AFTER INSERT OR UPDATE OR DELETE ON "golden_memo_ormppneu"
		FOR EACH ROW EXECUTE FUNCTION "ormpp_dw_golden_memo"();
