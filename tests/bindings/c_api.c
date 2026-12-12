#include "rivet.h"
#include <assert.h>
#include <string.h>

struct Seen {
    uint64_t revision;
    uint8_t present;
    size_t count;
};

static void observe(void *context, uint64_t rev, RivetSlice key, RivetSlice value, uint8_t present) {
    struct Seen *seen = context;
    assert(key.len == 1 && key.data[0] == 'k');
    if (present) {
        assert(value.len == 2 && memcmp(value.data, "\0\xff", 2) == 0);
    }
    seen->revision = rev;
    seen->present = present;
    seen->count++;
}

int main(void) {
    RivetDb *db = rivet_open(2);
    struct Seen seen = {0};
    RivetSlice key = {(const uint8_t *)"k", 1};
    RivetSlice value = {(const uint8_t *)"\0\xff", 2};
    RivetSlice bad_key = {(const uint8_t *)"\xff", 1};
    assert(db && rivet_open(0) == NULL);
    assert(rivet_put(db, bad_key, value) == 0);
    assert(rivet_put(db, key, value) == 1);
    assert(rivet_get(db, key, observe, &seen) == 1 && seen.revision == 1);
    RivetSubscription *cursor = rivet_snapshot(db, observe, &seen);
    RivetSubscription *slow = rivet_subscribe(db);
    assert(cursor && slow && seen.count == 2);
    assert(rivet_put(db, key, value) == 2);
    assert(rivet_remove_if_revision(db, key, 1) == 0);
    assert(rivet_take(db, key, observe, &seen) == 1 && seen.revision == 2);
    assert(rivet_drain(cursor, 10, observe, &seen, NULL) == 2);
    assert(seen.revision == 3 && !seen.present && seen.count == 5);
    assert(rivet_put(db, key, value) == 4);
    uint64_t oldest = 0;
    assert(rivet_drain(slow, 10, observe, &seen, &oldest) == RIVET_LAGGED && oldest == 3);
    rivet_close(db);
    assert(rivet_drain(cursor, 10, observe, &seen, NULL) == 1 && seen.revision == 4);
    rivet_unsubscribe(cursor);
    rivet_unsubscribe(slow);
    return 0;
}
