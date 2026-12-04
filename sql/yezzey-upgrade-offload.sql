CREATE EXTENSION yezzey VERSION '1.8.11';

SET client_min_messages TO WARNING;
-- Recreate the legacy catalog marker without moving the actual remote data.
CREATE TABLE legacy_offload_upgrade (i int) WITH (appendonly=true) DISTRIBUTED BY (i);
INSERT INTO legacy_offload_upgrade VALUES (1), (2), (3);

\! mkdir -p /tmp/yezzey_upgrade_offload_a /tmp/yezzey_upgrade_offload_b
CREATE TABLESPACE tab1 LOCATION '/tmp/yezzey_upgrade_offload_a';
CREATE TABLESPACE tab2 LOCATION '/tmp/yezzey_upgrade_offload_b';
CREATE TABLE legacy_offload_a (i int) WITH (appendonly) TABLESPACE tab1 DISTRIBUTED BY (i);
CREATE TABLE legacy_offload_b (i int) WITH (appendonly) TABLESPACE tab2 DISTRIBUTED BY (i);
INSERT INTO legacy_offload_a VALUES (11);
INSERT INTO legacy_offload_b VALUES (22);

-- start_ignore
SELECT yezzey_define_offload_policy('legacy_offload_upgrade');
SELECT yezzey_define_offload_policy('legacy_offload_a');
SELECT yezzey_define_offload_policy('legacy_offload_b');
-- end_ignore

INSERT INTO yezzey.offload_tablespace_map (reloid, origin_tablespace_name)
VALUES ('legacy_offload_a'::regclass, 'tab1'),
       ('legacy_offload_b'::regclass, 'tab2');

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
    table_oid oid;
BEGIN
    FOREACH table_oid IN ARRAY ARRAY[
        'legacy_offload_upgrade'::regclass::oid,
        'legacy_offload_a'::regclass::oid,
        'legacy_offload_b'::regclass::oid
    ] LOOP
        PERFORM mark_legacy_offload_on_segments(table_oid);

        UPDATE pg_catalog.pg_class
        SET reltablespace = 8555, reloptions = array_remove(reloptions, 'offloaded=true')
        WHERE oid = table_oid;
    END LOOP;
END;
$$;
DROP FUNCTION mark_legacy_offload_on_segments(oid);
RESET allow_segment_DML;
RESET allow_system_table_mods;

SELECT relfilenode AS saved_legacy_relfilenode FROM pg_class
WHERE relname = 'legacy_offload_upgrade' AND reltablespace = 8555 \gset

ALTER EXTENSION yezzey UPDATE TO '1.8.12';

SELECT relfilenode = :'saved_legacy_relfilenode'::oid
       AND 'offloaded=true' = ANY(reloptions) AS migrated
FROM pg_class WHERE relname = 'legacy_offload_upgrade';

TABLE legacy_offload_upgrade;

SELECT reltablespace = (SELECT oid FROM pg_tablespace WHERE spcname = 'tab1') AS restored
FROM pg_catalog.pg_class
WHERE relname = 'legacy_offload_a';

SELECT bool_and(reltablespace = (SELECT oid FROM pg_tablespace WHERE spcname = 'tab1')) AS restored
FROM gp_dist_random('pg_catalog.pg_class')
WHERE relname = 'legacy_offload_a';

SELECT reltablespace = (SELECT oid FROM pg_tablespace WHERE spcname = 'tab2') AS restored
FROM pg_catalog.pg_class
WHERE relname = 'legacy_offload_b';

SELECT bool_and(reltablespace = (SELECT oid FROM pg_tablespace WHERE spcname = 'tab2')) AS restored
FROM gp_dist_random('pg_catalog.pg_class')
WHERE relname = 'legacy_offload_b';

TABLE legacy_offload_a;
TABLE legacy_offload_b;

DROP TABLE legacy_offload_upgrade, legacy_offload_a, legacy_offload_b;
DROP TABLESPACE tab1;
DROP TABLESPACE tab2;
RESET client_min_messages;

DROP EXTENSION yezzey;
CHECKPOINT;
