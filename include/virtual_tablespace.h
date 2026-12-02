#ifndef YEZZEY_VIRTUAL_TABLESPACE
#define YEZZEY_VIRTUAL_TABLESPACE

#include "pg.h"
#include "yezzey_meta.h"

#ifdef __cplusplus
#define EXTERNC extern "C"
#else
#define EXTERNC
#endif

EXTERNC void YezzeyATExecSetTableSpace(Relation aorel, Oid reloid,
                                       Oid desttablespace_oid,
                                       Oid new_relfilenode);

#endif /* YEZZEY_VIRTUAL_TABLESPACE */