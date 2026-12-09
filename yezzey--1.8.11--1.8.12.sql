-- Add loader overloads without the destination-path parameter.

CREATE FUNCTION yezzey_load_relation(reloid OID)
RETURNS TABLE (status BOOLEAN)
AS 'MODULE_PATHNAME'
VOLATILE
EXECUTE ON MASTER
LANGUAGE C STRICT;

CREATE FUNCTION yezzey_load_relation_seg(reloid OID)
RETURNS TABLE (status BOOLEAN)
AS 'MODULE_PATHNAME'
VOLATILE
EXECUTE ON ALL SEGMENTS
LANGUAGE C STRICT;

-- Simplify by resolving the relation OID via regclass.

CREATE OR REPLACE FUNCTION yezzey_load_relation(load_nspname TEXT, load_relname TEXT)
RETURNS TABLE (status TEXT)
AS $$
DECLARE
    v_reloid OID;
BEGIN
    v_reloid := format('%I.%I', load_nspname, load_relname)::regclass::oid;

    PERFORM yezzey_load_relation_seg(v_reloid);
    PERFORM yezzey_load_relation(v_reloid);

    RETURN QUERY SELECT ('loaded relation ' || load_relname || ' to local storage')::TEXT;
END;
$$
LANGUAGE PLPGSQL;


CREATE OR REPLACE FUNCTION yezzey_define_offload_policy(
    i_offload_nspname TEXT,
    i_offload_relname TEXT,
    i_policy offload_policy DEFAULT 'remote_always'
)
RETURNS TABLE (status TEXT)
AS $$
DECLARE
    v_reloid OID;
BEGIN
    v_reloid := format('%I.%I', i_offload_nspname, i_offload_relname)::regclass::oid;

    IF EXISTS (
        SELECT
        FROM yezzey.offload_metadata
        WHERE reloid = v_reloid AND relpolicy = 1
    ) THEN
        RETURN QUERY SELECT 'relation ' || i_offload_relname || ' already offloaded';
        RETURN;
    END IF;

    PERFORM yezzey_define_relation_offload_policy_internal_seg(v_reloid);
    PERFORM yezzey_define_relation_offload_policy_internal(v_reloid);

    RETURN QUERY SELECT ('offloaded relation ' || i_offload_nspname ||'.'|| i_offload_relname || ' to external storage' )::TEXT;
END;
$$
LANGUAGE PLPGSQL;

DROP FUNCTION yezzey_define_relation_offload_policy_internal_prepare_master(OID);
DROP FUNCTION yezzey_define_relation_offload_policy_internal_prepare(OID);

CREATE FUNCTION yezzey.migrate_legacy_offload(
    relation_oid oid, origin_oid oid, verify_origin boolean
)
RETURNS void
LANGUAGE plpgsql VOLATILE STRICT
SET allow_system_table_mods TO on
SET allow_segment_DML TO on
AS $$
DECLARE
    file_oid oid;
    database_tablespace oid;
BEGIN
    SELECT relfilenode INTO file_oid
    FROM pg_catalog.pg_class
    WHERE oid = relation_oid AND reltablespace = 8555
      AND relstorage IN ('a', 'c');

    IF NOT FOUND THEN
        RAISE EXCEPTION 'Relation % is not a migratable Yezzey AO table', relation_oid;
    END IF;

    IF origin_oid = 0 THEN
        SELECT oid INTO STRICT origin_oid
        FROM pg_catalog.pg_tablespace
        WHERE spcname = 'pg_default';

        IF verify_origin AND EXISTS (
            SELECT FROM yezzey.yezzey_virtual_index AS vi
            WHERE vi.filenode = file_oid
              AND (vi.x_path IS NULL OR strpos(
                  vi.x_path,
                  format('/segments_005/seg%s/basebackups_005/yezzey/%s_',
                         vi.gp_segment_id, origin_oid)
              ) = 0)
        ) THEN
            RAISE EXCEPTION 'Cannot verify pg_default for legacy Yezzey relation %', relation_oid;
        END IF;
    END IF;

    IF origin_oid = 8555 OR NOT EXISTS (
        SELECT FROM pg_catalog.pg_tablespace WHERE oid = origin_oid
    ) THEN
        RAISE EXCEPTION 'Missing original tablespace for Yezzey relation %', relation_oid;
    END IF;

    SELECT dattablespace INTO STRICT database_tablespace
    FROM pg_catalog.pg_database WHERE datname = current_database();

    UPDATE pg_catalog.pg_class
    SET reltablespace = CASE WHEN origin_oid = database_tablespace THEN 0::oid ELSE origin_oid END,
        reloptions = ARRAY(
            SELECT option FROM unnest(reloptions) AS options(option)
            WHERE split_part(option, '=', 1) <> 'offloaded'
        ) || ARRAY['offloaded=true']
    WHERE oid = relation_oid;
END;
$$;

CREATE FUNCTION yezzey.migrate_legacy_offload_segments(oid, oid)
RETURNS void
LANGUAGE plpgsql VOLATILE STRICT EXECUTE ON ALL SEGMENTS
AS $$
BEGIN
    PERFORM yezzey.migrate_legacy_offload($1, $2, true);
END;
$$;

DO $$
DECLARE
    legacy_oid oid;
    origin_name name;
    origin_oid oid;
BEGIN
    FOR legacy_oid IN
        SELECT oid FROM pg_catalog.pg_class WHERE reltablespace = 8555
    LOOP
        IF NOT EXISTS (
            SELECT FROM yezzey.offload_metadata
            WHERE reloid = legacy_oid AND relpolicy = 1
        ) THEN
            RAISE EXCEPTION 'Missing offload policy for legacy Yezzey relation %',
                            legacy_oid::regclass;
        END IF;

        SELECT origin_tablespace_name INTO origin_name
        FROM yezzey.offload_tablespace_map
        WHERE reloid = legacy_oid;

        IF FOUND THEN
            SELECT oid INTO origin_oid
            FROM pg_catalog.pg_tablespace
            WHERE spcname = origin_name;

            IF NOT FOUND THEN
                RAISE EXCEPTION 'Missing original tablespace % for Yezzey relation %',
                                origin_name, legacy_oid::regclass;
            END IF;
        ELSE
            origin_oid := 0;
        END IF;

        EXECUTE format('LOCK TABLE %s IN ACCESS EXCLUSIVE MODE', legacy_oid::regclass);
        PERFORM yezzey.migrate_legacy_offload(legacy_oid, origin_oid, false);
        PERFORM yezzey.migrate_legacy_offload_segments(legacy_oid, origin_oid);
    END LOOP;

    IF EXISTS (
        SELECT FROM gp_dist_random('pg_catalog.pg_class')
        WHERE reltablespace = 8555
    ) THEN
        RAISE EXCEPTION 'Unmigrated Yezzey relations remain on segments';
    END IF;
END;
$$;

DROP FUNCTION yezzey.migrate_legacy_offload_segments(oid, oid);
DROP FUNCTION yezzey.migrate_legacy_offload(oid, oid, boolean);
DROP TABLE yezzey.offload_tablespace_map;
