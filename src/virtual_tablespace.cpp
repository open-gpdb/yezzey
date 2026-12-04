
/*
 * Yezzey
 */

#include "virtual_tablespace.h"
#include "url.h"
#include "virtual_index.h"
#include "yezzey_meta.h"

/*
 * Execute ALTER TABLE SET TABLESPACE for cases where there is no tuple
 * rewriting to be done, so we just want to copy the data as fast as possible.
 */
void YezzeyATExecSetTableSpace(Relation aorel, Oid reloid,
                               Oid desttablespace_oid) {
  /*
   * Need lock here in case we are recursing to toast table or index
   */

  /*
   * We cannot support moving mapped relations into different tablespaces.
   * (In particular this eliminates all shared catalogs.)
   */
  if (RelationIsMapped(aorel))
    ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                    errmsg("cannot move system relation \"%s\"",
                           RelationGetRelationName(aorel))));

  /*
   * Don't allow moving temp tables of other backends ... their local buffer
   * manager is not going to cope.
   */
  if (RELATION_IS_OTHER_TEMP(aorel))
    ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                    errmsg("cannot move temporary tables of other sessions")));

  /* We do not take care of TOAST relations here */

  /* Get a modifiable copy of the relation's pg_class row */
  auto pg_class = heap_open(RelationRelationId, RowExclusiveLock);

  auto tuple = SearchSysCacheCopy1(RELOID, ObjectIdGetDatum(reloid));
  if (!HeapTupleIsValid(tuple))
    elog(ERROR, "cache lookup failed for relation %u", reloid);

  auto rd_rel = (Form_pg_class)GETSTRUCT(tuple);

  /*
   * Since we copy the file directly without looking at the shared buffers,
   * we'd better first flush out any pages of the source relation that are
   * in shared buffers.  We assume no new changes will be made while we are
   * holding exclusive lock on the rel.
   */
  FlushRelationBuffers(aorel);

  /*
   * Relfilenodes are not unique in databases across tablespaces, so we need
   * to allocate a new one in the new tablespace.
   */
  /* Open old and new relation */
  /*
   * Create and copy all forks of the relation, and schedule unlinking of
   * old physical files.
   *
   * NOTE: any conflict in relfilenode value will be caught in
   * RelationCreateStorage().
   */
  /* data already copied */
  /*
   * Append-only tables now include init forks for unlogged tables, so we copy
   * over all forks. AO tables, so far, do not have visimap or fsm forks.
   */

  /* drop old relation, and close new one */
  if (desttablespace_oid == YEZZEYTABLESPACE_OID)
    RelationDropStorage(aorel);

  /* update the pg_class row */
  if (desttablespace_oid != YEZZEYTABLESPACE_OID) {
    rd_rel->relfilenode = GetNewRelFileNode(desttablespace_oid, NULL,
                                            aorel->rd_rel->relpersistence);
  }

  rd_rel->reltablespace = desttablespace_oid;

  simple_heap_update(pg_class, &tuple->t_self, tuple);
  CatalogUpdateIndexes(pg_class, tuple);

  InvokeObjectPostAlterHook(RelationRelationId, RelationGetRelid(aorel), 0);

  heap_freetuple(tuple);

  heap_close(pg_class, RowExclusiveLock);

  /* Make sure the reltablespace change is visible */
  CommandCounterIncrement();
  /* Clean up */
}

/* Legacy tables without an OTM entry were supported only in pg_default.
 * Check the indexed object keys before trusting that fallback. */
static void verifyDefaultOrigin(Relation rel) {
  if (Gp_role != GP_ROLE_EXECUTE)
    return;

  Oid reloid = RelationGetRelid(rel);
  Relation index = heap_open(YezzeyFindAuxIndex(reloid), AccessShareLock);
  ScanKeyData key;
  ScanKeyInit(&key, Anum_yezzey_virtual_index_filenode, BTEqualStrategyNumber,
              F_OIDEQ, ObjectIdGetDatum(rel->rd_node.relNode));
  SysScanDesc scan = systable_beginscan(index, InvalidOid, false,
                                        GetActiveSnapshot(), 1, &key);
  const auto prefix =
      yezzey_block_tablespace_path(DEFAULTTABLESPACE_OID, GpIdentity.segindex);
  HeapTuple tuple;
  while (HeapTupleIsValid(tuple = systable_getnext(scan))) {
    bool isnull;
    Datum path = heap_getattr(tuple, Anum_yezzey_virtual_x_path,
                              RelationGetDescr(index), &isnull);
    if (isnull)
      elog(ERROR, "missing external object path for Yezzey relation %u",
           reloid);

    char *key_path = TextDatumGetCString(path);
    bool matches = strstr(key_path, prefix.c_str()) != NULL;
    pfree(key_path);
    if (!matches)
      ereport(
          ERROR,
          (errcode(ERRCODE_DATA_EXCEPTION),
           errmsg("cannot verify original tablespace for Yezzey relation %u",
                  reloid),
           errdetail("The origin tablespace map has no entry and the external "
                     "object path does not match pg_default.")));
  }
  systable_endscan(scan);
  heap_close(index, AccessShareLock);
}

extern "C" {
PG_FUNCTION_INFO_V1(yezzey_migrate_legacy_offload);
Datum yezzey_migrate_legacy_offload(PG_FUNCTION_ARGS);
}

Datum yezzey_migrate_legacy_offload(PG_FUNCTION_ARGS) {
  const Oid reloid = PG_GETARG_OID(0);
  Oid origin = PG_GETARG_OID(1);
  if (!superuser())
    ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
                    errmsg("only a superuser can migrate Yezzey storage")));

  Relation rel = relation_open(reloid, AccessExclusiveLock);
  if (rel->rd_rel->reltablespace != YEZZEYTABLESPACE_OID ||
      !(RelationIsAoRows(rel) || RelationIsAoCols(rel)) ||
      RelationIsMapped(rel) || RELATION_IS_OTHER_TEMP(rel))
    ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                    errmsg("relation %u is not a migratable Yezzey AO table",
                           reloid)));

  if (!OidIsValid(origin)) {
    verifyDefaultOrigin(rel);
    origin = DEFAULTTABLESPACE_OID;
  }

  if (origin == YEZZEYTABLESPACE_OID || get_tablespace_name(origin) == NULL)
    ereport(ERROR,
            (errcode(ERRCODE_UNDEFINED_OBJECT),
             errmsg("original tablespace for Yezzey relation %u is missing",
                    reloid)));

  /* The virtual index and external keys still reference the old relfilenode. */
  setOffloadCatalogState(reloid, true, origin, InvalidOid);
  relation_close(rel, NoLock);
  PG_RETURN_VOID();
}
