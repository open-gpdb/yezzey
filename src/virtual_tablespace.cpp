
/*
 * Yezzey
 */

#include "virtual_tablespace.h"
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
