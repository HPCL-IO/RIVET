#ifndef RIVET_H
#define RIVET_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct RivetDb RivetDb;
typedef struct RivetSubscription RivetSubscription;

typedef struct {
    const uint8_t *data;
    size_t len;
} RivetSlice;

typedef void (*RivetVisit)(void *context, uint64_t revision, RivetSlice key,
                           RivetSlice value, uint8_t present);

enum { RIVET_INVALID = -1, RIVET_LAGGED = -2 };

RivetDb *rivet_open(size_t ring_capacity);
void rivet_close(RivetDb *db);
uint64_t rivet_put(const RivetDb *db, RivetSlice key, RivetSlice value);
int32_t rivet_get(const RivetDb *db, RivetSlice key, RivetVisit visit, void *context);
int32_t rivet_take(const RivetDb *db, RivetSlice key, RivetVisit visit, void *context);
int32_t rivet_remove_if_revision(const RivetDb *db, RivetSlice key, uint64_t revision);
RivetSubscription *rivet_subscribe(const RivetDb *db);
RivetSubscription *rivet_snapshot(const RivetDb *db, RivetVisit visit, void *context);
void rivet_unsubscribe(RivetSubscription *sub);
int64_t rivet_drain(RivetSubscription *sub, size_t limit, RivetVisit visit,
                    void *context, uint64_t *oldest_available);

#ifdef __cplusplus
}
#endif
#endif
