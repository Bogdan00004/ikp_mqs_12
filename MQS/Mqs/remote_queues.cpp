// remote_queues.cpp - spisak redova drugog servisa
//
// HashMapa se koristi kao skup: kljuc je ID reda, a vrednost je samo oznaka da postoji.
#include "remote_queues.h"
#include "hash_map.h"
#include "queues.h"

static SRWLOCK  s_lock = SRWLOCK_INIT;
static HashMap* s_ids = NULL;
static char     s_present;              // mapa ne prima NULL kao vrednost

bool remote_init()
{
    if (s_ids != NULL)
        return false;
    s_ids = hm_create((int)sizeof(int), 64);
    return s_ids != NULL;
}

void remote_destroy()
{
    hm_destroy(s_ids);
    s_ids = NULL;
}

// Nova mapa se pravi pre zakljucavanja, pa citaoci cekaju samo zamenu pokazivaca.
bool remote_set(const int* ids, int n)
{
    if (n < 0 || (ids == NULL && n > 0))
        return false;
    HashMap* fresh = hm_create((int)sizeof(int), 64);
    if (fresh == NULL)
        return false;
    for (int i = 0; i < n; ++i) {
        if (hm_get(fresh, &ids[i]) != NULL)
            continue;                           // ponovljen ID
        if (!hm_put(fresh, &ids[i], &s_present)) {
            hm_destroy(fresh);
            return false;
        }
    }

    AcquireSRWLockExclusive(&s_lock);
    HashMap* old = s_ids;
    s_ids = fresh;
    ReleaseSRWLockExclusive(&s_lock);
    hm_destroy(old);
    return true;
}

bool remote_has(int queueId)
{
    AcquireSRWLockShared(&s_lock);
    bool ok = hm_get(s_ids, &queueId) != NULL;
    ReleaseSRWLockShared(&s_lock);
    return ok;
}

bool remote_conflicts_with_local(const int* ids, int n)
{
    for (int i = 0; i < n; ++i)
        if (queue_find(ids[i]) != NULL)
            return true;
    return false;
}
