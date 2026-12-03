
/*
 * Yezzey
 */

#include "virtual_tablespace.h"
#include "yezzey_meta.h"
extern "C" {
#include "access/reloptions.h"
#include "nodes/makefuncs.h"
}
/*
 * Execute ALTER TABLE SET TABLESPACE for cases where there is no tuple
 * rewriting to be done, so we just want to copy the data as fast as possible.
 */
void YezzeyATExecSetTableSpace(Relation aorel, Oid reloid,
                               Oid desttablespace_oid, Oid new_relfilenode) {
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

  auto pg_class = heap_open(RelationRelationId, RowExclusiveLock);
  auto tuple = SearchSysCache1(RELOID, ObjectIdGetDatum(reloid));
  if (!HeapTupleIsValid(tuple))
    elog(ERROR, "cache lookup failed for relation %u", reloid);

  const bool offloading = desttablespace_oid == YEZZEYTABLESPACE_OID;
  bool isnull;
  Datum options =
      SysCacheGetAttr(RELOID, tuple, Anum_pg_class_reloptions, &isnull);
  List *defs = list_make1(makeDefElem(pstrdup("offloaded"), NULL));
  Datum newOptions = transformRelOptions(isnull ? (Datum)0 : options, defs,
                                         NULL, NULL, false, !offloading);

  Datum values[Natts_pg_class] = {};
  bool nulls[Natts_pg_class] = {};
  bool replace[Natts_pg_class] = {};
  values[Anum_pg_class_reloptions - 1] = newOptions;
  nulls[Anum_pg_class_reloptions - 1] = newOptions == (Datum)0;
  replace[Anum_pg_class_reloptions - 1] = true;

  if (offloading) {
    FlushRelationBuffers(aorel);
    RelationDropStorage(aorel);
  } else {
    values[Anum_pg_class_relfilenode - 1] = ObjectIdGetDatum(new_relfilenode);
    replace[Anum_pg_class_relfilenode - 1] = true;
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
