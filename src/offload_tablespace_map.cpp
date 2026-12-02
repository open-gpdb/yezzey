/*
 * file: src/offload_tablespace_map.cpp
 */

#include "offload.h"
#include "offload_policy.h"
#include "pg.h"
#include "yezzey_heap_api.h"

#include "gucs.h"

#include <map>

#include "cdb/cdbvars.h"

#include "offload_tablespace_map.h"

const std::string offload_tablespace_map_relname = "offload_tablespace_map";

static Oid YezzeyResolveTablespaceMapOid() {
  if (!use_otm_feature) {
    return InvalidOid;
  }

  /* SELECT FROM pg_catalog.pg_class WHERE relname = 'offload_tablespace_map'
   * and relnamespace = 8001; */
  auto snap = RegisterSnapshot(GetTransactionSnapshot());
  ScanKeyData skey[2];

  auto classrel = yezzey_relation_open(RelationRelationId, RowExclusiveLock);

  ScanKeyInit(&skey[0], Anum_pg_class_relname, BTEqualStrategyNumber, F_NAMEEQ,
              CStringGetDatum(offload_tablespace_map_relname.c_str()));

  ScanKeyInit(&skey[1], Anum_pg_class_relnamespace, BTEqualStrategyNumber,
              F_OIDEQ, ObjectIdGetDatum(YEZZEY_AUX_NAMESPACE));

  auto scan = yezzey_systable_beginscan(classrel, ClassNameNspIndexId, true,
                                        snap, 2, skey);

  auto oldtuple = yezzey_systable_getnext(scan);

  /* No map relation created. return invalid oid */
  if (!HeapTupleIsValid(oldtuple)) {
    yezzey_systable_endscan(scan);
    UnregisterSnapshot(snap);
    yezzey_relation_close(classrel, RowExclusiveLock);
    return InvalidOid;
  }

  Oid yezzey_tablespace_map_oid = HeapTupleGetOid(oldtuple);

  yezzey_systable_endscan(scan);
  UnregisterSnapshot(snap);
  yezzey_relation_close(classrel, RowExclusiveLock);

  return yezzey_tablespace_map_oid;
}

static std::map<std::string, std::string> yezzey_otm_hint;

static std::string y_stringify_rv(const char *nspname, const char *relname) {
  std::string ret;

  ret += nspname;
  ret += '.';
  ret += relname;

  return ret;
}

Oid YezzeyGetRelationOriginTablespaceOid(const char *nspname,
                                         const char *relname, Oid i_reloid) {
  auto scpname = YezzeyGetRelationOriginTablespace(nspname, relname, i_reloid);
  return get_tablespace_oid(scpname.c_str(), false);
}

std::string YezzeyGetRelationOriginTablespace(const char *nspname,
                                              const char *relname,
                                              Oid i_reloid) {
  HeapTuple offtuple;

  if (nspname != NULL && relname != NULL) {
    auto key = y_stringify_rv(nspname, relname);
    if (yezzey_otm_hint.count(key)) {
      return yezzey_otm_hint[key];
    }
  }

  auto yezzey_tablespace_map_oid = YezzeyResolveTablespaceMapOid();

  /* No map relation created. Assume pg_default by default */
  if (yezzey_tablespace_map_oid == InvalidOid) {
    return "pg_default";
  }

  auto snap = RegisterSnapshot(GetTransactionSnapshot());

  /* SELECT FROM yezzey.offload_tablespace_map WHERE reloid = i_reloid; */
  auto offload_tablespace_map_rel =
      yezzey_relation_open(yezzey_tablespace_map_oid, RowExclusiveLock);

  ScanKeyData offskey[1];

  ScanKeyInit(&offskey[0], Anum_offload_tablespace_map_reloid,
              BTEqualStrategyNumber, F_OIDEQ, ObjectIdGetDatum(i_reloid));

  auto scanoff = yezzey_beginscan(offload_tablespace_map_rel, snap, 1, offskey);
  offtuple = heap_getnext(scanoff, ForwardScanDirection);
  /* No map tuple created. Assume 'pg_default' by default */
  if (!HeapTupleIsValid(offtuple)) {
    heap_close(offload_tablespace_map_rel, RowExclusiveLock);

    yezzey_endscan(scanoff);
    UnregisterSnapshot(snap);

    /* should be OK */
    if (Gp_role == GP_ROLE_UTILITY || Gp_role == GP_ROLE_DISPATCH) {
      return "pg_default";
    }

    elog(ERROR, "failed to map relation %d (%s.%s) to its origin tablespace",
         i_reloid, nspname, relname);
  }

  auto rv = ((Form_offload_tablespace_map)GETSTRUCT(offtuple))
                ->origin_tablespace_name;

  auto tablespaceName = rv.data;

  elog(DEBUG3, "YezzeyGetRelationOriginTablespace: resolved name %s",
       tablespaceName);

  auto tablespace_val = std::string(tablespaceName);

  heap_close(offload_tablespace_map_rel, RowExclusiveLock);

  yezzey_endscan(scanoff);
  UnregisterSnapshot(snap);

  return tablespace_val;
}

void YezzeyCopyOTM(const RangeVar *rv, Oid sourceRelationOid) {
  auto val = YezzeyGetRelationOriginTablespace(rv->schemaname, rv->relname,
                                               sourceRelationOid);

  auto key = y_stringify_rv(rv->schemaname, rv->relname);

  auto r = relation_open(sourceRelationOid, NoLock);

  auto key_origin = y_stringify_rv(get_namespace_name(r->rd_rel->relnamespace),
                                   RelationGetRelationName(r));
  yezzey_otm_hint[key_origin] = val;

  yezzey_otm_hint[key] = val;

  relation_close(r, NoLock);
}

void YezzeyPreassignOTM(Oid targRelationOid, Oid sourceRelationOid) {
  auto r = try_relation_open(sourceRelationOid, NoLock, false);

  if (r == NULL)
    return;

  /* If not yezzey, we do not care */
  if (r->rd_rel->reltablespace == YEZZEYTABLESPACE_OID) {

    auto val = YezzeyGetRelationOriginTablespace(NULL, NULL, sourceRelationOid);

    auto r2 = relation_open(targRelationOid, NoLock);

    auto key = y_stringify_rv(get_namespace_name(r2->rd_rel->relnamespace),
                              RelationGetRelationName(r2));

    auto key_origin =
        y_stringify_rv(get_namespace_name(r->rd_rel->relnamespace),
                       RelationGetRelationName(r));
    yezzey_otm_hint[key_origin] = val;

    yezzey_otm_hint[key] = val;

    relation_close(r2, NoLock);
  }
  relation_close(r, NoLock);
}
