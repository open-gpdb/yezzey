
CREATE EXTENSION yezzey VERSION '1.0';

ALTER EXTENSION yezzey UPDATE TO '1.8';

ALTER EXTENSION yezzey UPDATE TO '1.8.1';

ALTER EXTENSION yezzey UPDATE TO '1.8.2';

ALTER EXTENSION yezzey UPDATE TO '1.8.3';

ALTER EXTENSION yezzey UPDATE TO '1.8.4';

ALTER EXTENSION yezzey UPDATE TO '1.8.5';

ALTER EXTENSION yezzey UPDATE TO '1.8.6';

ALTER EXTENSION yezzey UPDATE TO '1.8.7';

ALTER EXTENSION yezzey UPDATE TO '1.8.8';

ALTER EXTENSION yezzey UPDATE TO '1.8.11';

ALTER EXTENSION yezzey UPDATE TO '1.8.12';

SET client_min_messages TO WARNING;
-- Recreate the legacy catalog marker without moving the actual remote data.
CREATE TABLE legacy_offload_upgrade (i int) WITH (appendonly=true) DISTRIBUTED BY (i);
INSERT INTO legacy_offload_upgrade VALUES (1), (2), (3);
DO $$
BEGIN
    PERFORM yezzey_define_offload_policy('legacy_offload_upgrade');
END;
$$;
CREATE TEMP TABLE saved_legacy_relfilenode AS
SELECT relfilenode FROM pg_class WHERE oid = 'legacy_offload_upgrade'::regclass
DISTRIBUTED RANDOMLY;
SET allow_system_table_mods = on;
SET allow_segment_DML = on;
CREATE FUNCTION mark_legacy_offload_on_segments(oid) RETURNS void
LANGUAGE SQL VOLATILE EXECUTE ON ALL SEGMENTS AS $$
    UPDATE pg_catalog.pg_class
    SET reltablespace = 8555, reloptions = array_remove(reloptions, 'offloaded=true')
    WHERE oid = $1;
$$;
DO $$
DECLARE
    table_oid oid := 'legacy_offload_upgrade'::regclass::oid;
BEGIN
    PERFORM mark_legacy_offload_on_segments(table_oid);
    UPDATE pg_catalog.pg_class
    SET reltablespace = 8555, reloptions = array_remove(reloptions, 'offloaded=true')
    WHERE oid = table_oid;
END;
$$;
DROP FUNCTION mark_legacy_offload_on_segments(oid);
RESET allow_segment_DML;
RESET allow_system_table_mods;

SELECT count(*) > 1
       AND bool_and(reltablespace = 8555
                    AND NOT COALESCE('offloaded=true' = ANY(reloptions), false))
       AS legacy_on_all_nodes
FROM (
    SELECT reltablespace, reloptions FROM pg_catalog.pg_class
    WHERE oid = 'legacy_offload_upgrade'::regclass
    UNION ALL
    SELECT reltablespace, reloptions FROM gp_dist_random('pg_catalog.pg_class')
    WHERE oid = 'legacy_offload_upgrade'::regclass
) AS catalogs;

ALTER EXTENSION yezzey UPDATE TO '1.8.13';

SELECT relfilenode = (SELECT relfilenode FROM saved_legacy_relfilenode)
       AND 'offloaded=true' = ANY(reloptions) AS migrated
FROM pg_class WHERE oid = 'legacy_offload_upgrade'::regclass;
SELECT count(*) FROM legacy_offload_upgrade;
DROP TABLE legacy_offload_upgrade, saved_legacy_relfilenode;
RESET client_min_messages;

DROP EXTENSION yezzey;
CHECKPOINT;
