BEGIN;

DELETE FROM ormpp_dualwrite_queue
			WHERE tbl = $1 AND pk = $2 AND tenant_id = $3 AND geo = $4 AND op = 'insert' AND attempts > 0;
-- args: "golden_memo", "00000000-0000-7000-8000-000000000001", "00000000-0000-7000-8000-0000000000a1", "local"

INSERT INTO ormpp_dualwrite_queue
			(tbl, pk, op, changed_at, tenant_id, geo, attempts, last_error, retry_at)
			VALUES ($1, $2, 'insert', $3, $4, $5, 1, $6, $7);
-- args: "golden_memo", "00000000-0000-7000-8000-000000000001", "<time>", "00000000-0000-7000-8000-0000000000a1", "local", "Wert passt nicht", "<time>"

COMMIT;

UPDATE ormpp_dualwrite_queue SET attempts = attempts + 1, last_error = $1, retry_at = $2
		WHERE id = $3 AND tbl = $4 AND pk = $5;
-- args: "Wert passt nicht", "<time>", 5, "golden_memo", "00000000-0000-7000-8000-000000000001"

SELECT COUNT(*) FROM ormpp_dualwrite_queue q WHERE EXISTS (SELECT 1 FROM ormpp_dualwrite_queue f
	WHERE f.attempts > 0 AND f.tbl = q.tbl AND f.pk = q.pk AND f.id <= q.id
	AND (f.tenant_id = q.tenant_id OR f.tenant_id = '' OR q.tenant_id = ''));
