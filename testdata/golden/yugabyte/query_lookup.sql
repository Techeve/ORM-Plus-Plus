SELECT "id", "token", "memo", "token_lookup" FROM "golden_secret" WHERE tenant_id = $1 AND "token_lookup" = $2;
-- args: "00000000-0000-7000-8000-0000000000a1", x'0278bd115daf0684f331e0469d24c25e485cb72a3f6ba21b101ec52d7f895bc8d5'

SELECT "id", "token", "memo", "token_lookup" FROM "golden_secret" WHERE tenant_id = $1 AND "token_lookup" = ANY($2::BYTEA[]);
-- args: "00000000-0000-7000-8000-0000000000a1", [x'0278bd115daf0684f331e0469d24c25e485cb72a3f6ba21b101ec52d7f895bc8d5', x'025ba9945d2bbd3edfec71e4e6fe4627d35ed1e1c2d12626e2b78f9938e31eeeb2']

SELECT "id", "token", "memo", "token_lookup" FROM "golden_secret" WHERE tenant_id = $1 AND "token_lookup" <> $2;
-- args: "00000000-0000-7000-8000-0000000000a1", x'0278bd115daf0684f331e0469d24c25e485cb72a3f6ba21b101ec52d7f895bc8d5'

SELECT "id", "token", "memo", "token_lookup" FROM "golden_secret" WHERE tenant_id = $1 AND "token_lookup" IS NULL;
-- args: "00000000-0000-7000-8000-0000000000a1"
