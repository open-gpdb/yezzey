#ifndef YEZZEY_VIRTUAL_TABLESPACE
#define YEZZEY_VIRTUAL_TABLESPACE

#include "pg.h"
#include "yezzey_meta.h"

#ifdef __cplusplus
#define EXTERNC extern "C"
#else
#define EXTERNC
#endif

/* Keep existing offloaded tables usable until the legacy format is retired. */
static inline bool YezzeyRelationIsOffloaded(Relation rel) {
  return rel->rd_node.spcNode == YEZZEYTABLESPACE_OID ||
         RelationIsOffloaded(rel);
}

EXTERNC void YezzeyATExecSetTableSpace(Relation aorel, Oid reloid,
                                       Oid desttablespace_oid,
                                       Oid new_relfilenode);

#endif /* YEZZEY_VIRTUAL_TABLESPACE */