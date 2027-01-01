BEGIN;

DELETE FROM ormpp_dualwrite_queue
			WHERE tbl = ? AND pk = ? AND tenant_id = ? AND geo = ? AND op = 'insert' AND attempts > 0;
-- args: "golden_memo", "00000000-0000-7000-8000-000000000001", "00000000-0000-7000-8000-0000000000a1", "local"

INSERT INTO ormpp_dualwrite_queue
			(tbl, pk, op, changed_at, tenant_id, geo, attempts, last_error, retry_at)
			VALUES (?, ?, 'insert', ?, ?, ?, 1, ?, ?);
-- args: "golden_memo", "00000000-0000-7000-8000-000000000001", "<time>", "00000000-0000-7000-8000-0000000000a1", "local", "Wert passt nicht", "<time>"

COMMIT;

UPDATE ormpp_dualwrite_queue SET attempts = attempts + 1, last_error = ?, retry_at = ?
		WHERE id = ? AND tbl = ? AND pk = ?;
-- args: "Wert passt nicht", "<time>", 5, "golden_memo", "00000000-0000-7000-8000-000000000001"

SELECT COUNT(*) FROM ormpp_dualwrite_queue q WHERE EXISTS (SELECT 1 FROM ormpp_dualwrite_queue f
	WHERE f.attempts > 0 AND f.tbl = q.tbl AND f.pk = q.pk AND f.id <= q.id
	AND (f.tenant_id = q.tenant_id OR f.tenant_id = '' OR q.tenant_id = ''));
