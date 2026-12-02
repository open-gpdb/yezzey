
/*
 * Yezzey
 */

#include "virtual_tablespace.h"
#include "url.h"
#include "virtual_index.h"
#include "yezzey_meta.h"
extern "C" {
#include "access/reloptions.h"
#include "nodes/makefuncs.h"
}
static void setOffloadCatalogState(Oid reloid, bool offloaded,
                                   Oid desttablespace_oid,
                                   Oid new_relfilenode) {
  auto pg_class = heap_open(RelationRelationId, RowExclusiveLock);
  auto tuple = SearchSysCache1(RELOID, ObjectIdGetDatum(reloid));
  if (!HeapTupleIsValid(tuple))
    elog(ERROR, "cache lookup failed for relation %u", reloid);

  bool isnull;
  Datum options =
      SysCacheGetAttr(RELOID, tuple, Anum_pg_class_reloptions, &isnull);
  List *defs = list_make1(makeDefElem(pstrdup("offloaded"), NULL));
  Datum newOptions = transformRelOptions(isnull ? (Datum)0 : options, defs,
                                         NULL, NULL, false, !offloaded);

  Datum values[Natts_pg_class] = {};
  bool nulls[Natts_pg_class] = {};
  bool replace[Natts_pg_class] = {};
  values[Anum_pg_class_reloptions - 1] = newOptions;
  nulls[Anum_pg_class_reloptions - 1] = newOptions == (Datum)0;
  replace[Anum_pg_class_reloptions - 1] = true;

  if (OidIsValid(new_relfilenode)) {
    values[Anum_pg_class_relfilenode - 1] = ObjectIdGetDatum(new_relfilenode);
    replace[Anum_pg_class_relfilenode - 1] = true;
  }
  if (OidIsValid(desttablespace_oid)) {
    Oid catalogTablespace = desttablespace_oid == MyDatabaseTableSpace
                                ? InvalidOid
                                : desttablespace_oid;
    values[Anum_pg_class_reltablespace - 1] =
        ObjectIdGetDatum(catalogTablespace);
    replace[Anum_pg_class_reltablespace - 1] = true;
  }

  HeapTuple newtuple = heap_modify_tuple(tuple, RelationGetDescr(pg_class),
                                         values, nulls, replace);
  simple_heap_update(pg_class, &newtuple->t_self, newtuple);
  CatalogUpdateIndexes(pg_class, newtuple);
  InvokeObjectPostAlterHook(RelationRelationId, reloid, 0);
  heap_freetuple(newtuple);
  ReleaseSysCache(tuple);

  heap_close(pg_class, RowExclusiveLock);

  /* Make the new reloptions and relfilenode visible to the caller. */
  CommandCounterIncrement();
}

void YezzeyATExecSetTableSpace(Relation aorel, Oid reloid,
                               Oid desttablespace_oid, Oid new_relfilenode) {
  if (RelationIsMapped(aorel))
    ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                    errmsg("cannot change storage for a mapped relation")));
  if (RELATION_IS_OTHER_TEMP(aorel))
    ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                    errmsg("cannot change storage for another session's "
                           "temporary relation")));

  const bool offloading = !OidIsValid(new_relfilenode);
  if (offloading) {
    FlushRelationBuffers(aorel);
    RelationDropStorage(aorel);
  }
  setOffloadCatalogState(reloid, offloading, desttablespace_oid,
                         new_relfilenode);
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
