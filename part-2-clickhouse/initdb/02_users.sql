-- `default` is defined in users.xml (read-only storage), so its password cannot be
-- set from SQL: it comes from CLICKHOUSE_PASSWORD in .env via docker-compose.yml.

CREATE SETTINGS PROFILE IF NOT EXISTS analyst_ro_profile
SETTINGS
    readonly           = 1,          -- SELECT only; changing any setting is forbidden too
    max_memory_usage   = 2000000000, -- 2 GB per query
    max_execution_time = 30;         -- seconds per query

-- Only the hex SHA-256 of the password is stored; plaintext is in .env.example.
CREATE USER IF NOT EXISTS analyst_ro
    IDENTIFIED WITH sha256_hash BY '5e00d8a9061db1e8205afd003b4424013d118d212eb6fdc1e1d0de5bba004cce'
    DEFAULT DATABASE analytics
    SETTINGS PROFILE analyst_ro_profile;

CREATE QUOTA IF NOT EXISTS analyst_ro_quota
    KEYED BY user_name
    FOR INTERVAL 1 hour MAX queries = 100
    TO analyst_ro;

GRANT SELECT ON analytics.* TO analyst_ro;
