SET yb_wait_for_backends_catalog_version_timeout = 60000;

SELECT c.relname, t.relname, x.indisunique, x.indisvalid AND x.indisready,
			EXISTS (SELECT 1 FROM pg_inherits h WHERE h.inhrelid = x.indexrelid),
			NOT EXISTS (SELECT 1 FROM pg_inherits h
				JOIN pg_class ci ON ci.oid = h.inhrelid
				JOIN pg_index cx ON cx.indexrelid = h.inhrelid
				JOIN pg_class ct ON ct.oid = cx.indrelid
				WHERE h.inhparent = x.indexrelid AND ci.reltablespace <> ct.reltablespace),
			-- indnullsnotdistinct kennt erst PostgreSQL 15, über JSON auch ältere Server.
			x.indpred IS NOT NULL OR COALESCE((pg_catalog.to_jsonb(x)->>'indnullsnotdistinct'::pg_catalog.text)::boolean, false),
			COALESCE(a.attname, '')
		FROM pg_index x
		JOIN pg_class c ON c.oid = x.indexrelid
		JOIN pg_class t ON t.oid = x.indrelid
		CROSS JOIN LATERAL pg_catalog.unnest(x.indkey::int2[]) WITH ORDINALITY AS k(attnum, ord)
		LEFT JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = k.attnum
		WHERE t.relnamespace = pg_catalog.current_schema()::pg_catalog.regnamespace::pg_catalog.oid AND k.ord <= x.indnkeyatts
		ORDER BY c.relname, k.ord;

SELECT c.relname, t.relname, x.indisunique, x.indisvalid AND x.indisready,
			EXISTS (SELECT 1 FROM pg_inherits h WHERE h.inhrelid = x.indexrelid),
			NOT EXISTS (SELECT 1 FROM pg_inherits h
				JOIN pg_class ci ON ci.oid = h.inhrelid
				JOIN pg_index cx ON cx.indexrelid = h.inhrelid
				JOIN pg_class ct ON ct.oid = cx.indrelid
				WHERE h.inhparent = x.indexrelid AND ci.reltablespace <> ct.reltablespace),
			-- indnullsnotdistinct kennt erst PostgreSQL 15, über JSON auch ältere Server.
			x.indpred IS NOT NULL OR COALESCE((pg_catalog.to_jsonb(x)->>'indnullsnotdistinct'::pg_catalog.text)::boolean, false),
			COALESCE(a.attname, '')
		FROM pg_index x
		JOIN pg_class c ON c.oid = x.indexrelid
		JOIN pg_class t ON t.oid = x.indrelid
		CROSS JOIN LATERAL pg_catalog.unnest(x.indkey::int2[]) WITH ORDINALITY AS k(attnum, ord)
		LEFT JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = k.attnum
		WHERE t.relnamespace = pg_catalog.current_schema()::pg_catalog.regnamespace::pg_catalog.oid AND k.ord <= x.indnkeyatts
		ORDER BY c.relname, k.ord;

SELECT relkind FROM pg_class
		WHERE relname = $1 AND relnamespace = pg_catalog.current_schema()::pg_catalog.regnamespace::pg_catalog.oid
		  AND relkind IN ('r', 'p');
-- args: "golden_project"

SET LOCAL lock_timeout = '3s'; CREATE INDEX "ixn_6245c8b2e85b844c" ON ONLY "golden_project" ("tenant_id", "status", "created_at");

SELECT c.relname, COALESCE(ts.spcname, '')
		FROM pg_inherits h
		JOIN pg_class c ON c.oid = h.inhrelid
		JOIN pg_class t ON t.oid = h.inhparent
		LEFT JOIN pg_tablespace ts ON ts.oid = c.reltablespace
		WHERE t.relname = $1 AND t.relnamespace = pg_catalog.current_schema()::pg_catalog.regnamespace::pg_catalog.oid
			AND NOT EXISTS (SELECT 1 FROM pg_inherits ih
				JOIN pg_class i ON i.oid = ih.inhparent
				JOIN pg_index x ON x.indexrelid = ih.inhrelid
				WHERE i.relname = $2 AND i.relnamespace = t.relnamespace AND x.indrelid = c.oid)
		ORDER BY c.relname;
-- args: "golden_project", "ixn_6245c8b2e85b844c"

SELECT c.relname, t.relname, x.indisunique, x.indisvalid AND x.indisready,
			EXISTS (SELECT 1 FROM pg_inherits h WHERE h.inhrelid = x.indexrelid),
			NOT EXISTS (SELECT 1 FROM pg_inherits h
				JOIN pg_class ci ON ci.oid = h.inhrelid
				JOIN pg_index cx ON cx.indexrelid = h.inhrelid
				JOIN pg_class ct ON ct.oid = cx.indrelid
				WHERE h.inhparent = x.indexrelid AND ci.reltablespace <> ct.reltablespace),
			-- indnullsnotdistinct kennt erst PostgreSQL 15, über JSON auch ältere Server.
			x.indpred IS NOT NULL OR COALESCE((pg_catalog.to_jsonb(x)->>'indnullsnotdistinct'::pg_catalog.text)::boolean, false),
			COALESCE(a.attname, '')
		FROM pg_index x
		JOIN pg_class c ON c.oid = x.indexrelid
		JOIN pg_class t ON t.oid = x.indrelid
		CROSS JOIN LATERAL pg_catalog.unnest(x.indkey::int2[]) WITH ORDINALITY AS k(attnum, ord)
		LEFT JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = k.attnum
		WHERE t.relnamespace = pg_catalog.current_schema()::pg_catalog.regnamespace::pg_catalog.oid AND k.ord <= x.indnkeyatts
		ORDER BY c.relname, k.ord;

CREATE INDEX CONCURRENTLY "golden_proje_a9563d21_tenant_id_status_created_6245c8b2e85b844c" ON "golden_project_geo_default" ("tenant_id", "status", "created_at");

SET LOCAL lock_timeout = '3s'; ALTER INDEX "ixn_6245c8b2e85b844c" ATTACH PARTITION "golden_proje_a9563d21_tenant_id_status_created_6245c8b2e85b844c";

CREATE INDEX CONCURRENTLY "golden_project_geo_eu_tenant_id_status_created_6245c8b2e85b844c" ON "golden_project_geo_eu" ("tenant_id", "status", "created_at") TABLESPACE "eu_space";

SET LOCAL lock_timeout = '3s'; ALTER INDEX "ixn_6245c8b2e85b844c" ATTACH PARTITION "golden_project_geo_eu_tenant_id_status_created_6245c8b2e85b844c";

SELECT c.relname, t.relname, x.indisunique, x.indisvalid AND x.indisready,
			EXISTS (SELECT 1 FROM pg_inherits h WHERE h.inhrelid = x.indexrelid),
			NOT EXISTS (SELECT 1 FROM pg_inherits h
				JOIN pg_class ci ON ci.oid = h.inhrelid
				JOIN pg_index cx ON cx.indexrelid = h.inhrelid
				JOIN pg_class ct ON ct.oid = cx.indrelid
				WHERE h.inhparent = x.indexrelid AND ci.reltablespace <> ct.reltablespace),
			-- indnullsnotdistinct kennt erst PostgreSQL 15, über JSON auch ältere Server.
			x.indpred IS NOT NULL OR COALESCE((pg_catalog.to_jsonb(x)->>'indnullsnotdistinct'::pg_catalog.text)::boolean, false),
			COALESCE(a.attname, '')
		FROM pg_index x
		JOIN pg_class c ON c.oid = x.indexrelid
		JOIN pg_class t ON t.oid = x.indrelid
		CROSS JOIN LATERAL pg_catalog.unnest(x.indkey::int2[]) WITH ORDINALITY AS k(attnum, ord)
		LEFT JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = k.attnum
		WHERE t.relnamespace = pg_catalog.current_schema()::pg_catalog.regnamespace::pg_catalog.oid AND k.ord <= x.indnkeyatts
		ORDER BY c.relname, k.ord;

SELECT relkind FROM pg_class
		WHERE relname = $1 AND relnamespace = pg_catalog.current_schema()::pg_catalog.regnamespace::pg_catalog.oid
		  AND relkind IN ('r', 'p');
-- args: "golden_project"

SET LOCAL lock_timeout = '3s'; DROP INDEX IF EXISTS "ix_golden_project_status_created_at";

SET LOCAL lock_timeout = '3s'; ALTER INDEX "ixn_6245c8b2e85b844c" RENAME TO "ix_golden_project_status_created_at";

SELECT c.relname, t.relname, x.indisunique, x.indisvalid AND x.indisready,
			EXISTS (SELECT 1 FROM pg_inherits h WHERE h.inhrelid = x.indexrelid),
			NOT EXISTS (SELECT 1 FROM pg_inherits h
				JOIN pg_class ci ON ci.oid = h.inhrelid
				JOIN pg_index cx ON cx.indexrelid = h.inhrelid
				JOIN pg_class ct ON ct.oid = cx.indrelid
				WHERE h.inhparent = x.indexrelid AND ci.reltablespace <> ct.reltablespace),
			-- indnullsnotdistinct kennt erst PostgreSQL 15, über JSON auch ältere Server.
			x.indpred IS NOT NULL OR COALESCE((pg_catalog.to_jsonb(x)->>'indnullsnotdistinct'::pg_catalog.text)::boolean, false),
			COALESCE(a.attname, '')
		FROM pg_index x
		JOIN pg_class c ON c.oid = x.indexrelid
		JOIN pg_class t ON t.oid = x.indrelid
		CROSS JOIN LATERAL pg_catalog.unnest(x.indkey::int2[]) WITH ORDINALITY AS k(attnum, ord)
		LEFT JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = k.attnum
		WHERE t.relnamespace = pg_catalog.current_schema()::pg_catalog.regnamespace::pg_catalog.oid AND k.ord <= x.indnkeyatts
		ORDER BY c.relname, k.ord;

RESET yb_wait_for_backends_catalog_version_timeout;
