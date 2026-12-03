CREATE FUNCTION yezzey.migrate_legacy_offload_master(oid, oid)
RETURNS void
AS 'MODULE_PATHNAME', 'yezzey_migrate_legacy_offload'
LANGUAGE C VOLATILE STRICT EXECUTE ON MASTER;

CREATE FUNCTION yezzey.migrate_legacy_offload_segments(oid, oid)
RETURNS void
AS 'MODULE_PATHNAME', 'yezzey_migrate_legacy_offload'
LANGUAGE C VOLATILE STRICT EXECUTE ON ALL SEGMENTS;

DO $$
DECLARE
    legacy_oid oid;
    origin_name name;
    origin_oid oid;
BEGIN
    FOR legacy_oid IN
        SELECT oid FROM pg_catalog.pg_class WHERE reltablespace = 8555 ORDER BY oid
    LOOP
        IF NOT EXISTS (
            SELECT 1 FROM yezzey.offload_metadata
            WHERE reloid = legacy_oid AND relpolicy = 1
        ) THEN
            RAISE EXCEPTION 'Missing offload policy for legacy Yezzey relation %',
                            legacy_oid::regclass;
        END IF;

        SELECT origin_tablespace_name INTO origin_name
        FROM yezzey.offload_tablespace_map
        WHERE reloid = legacy_oid;

        IF NOT FOUND THEN
            -- The storage code verifies the pg_default fallback on each segment.
            origin_oid := 0;
        ELSE
            SELECT oid INTO origin_oid
            FROM pg_catalog.pg_tablespace
            WHERE spcname = origin_name;

            IF NOT FOUND THEN
                RAISE EXCEPTION 'Missing original tablespace % for Yezzey relation %',
                                origin_name, legacy_oid::regclass;
            END IF;
        END IF;

        PERFORM yezzey.migrate_legacy_offload_master(legacy_oid, origin_oid);
        PERFORM yezzey.migrate_legacy_offload_segments(legacy_oid, origin_oid);
    END LOOP;

    IF EXISTS (
        SELECT 1 FROM gp_dist_random('pg_catalog.pg_class')
        WHERE reltablespace = 8555
    ) THEN
        RAISE EXCEPTION 'Unmigrated Yezzey relations remain on segments';
    END IF;
END;
$$;

DROP FUNCTION yezzey.migrate_legacy_offload_segments(oid, oid);
DROP FUNCTION yezzey.migrate_legacy_offload_master(oid, oid);
DROP TABLE yezzey.offload_tablespace_map;
