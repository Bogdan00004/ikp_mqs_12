// hash_map.cpp - HashMapa: niz bucket-a, svaki je lancana lista cvorova.
// Kad broj elemenata predje dvostruki broj bucket-a, broj bucket-a se udvostruci.
#include "hash_map.h"
#include <stdlib.h>
#include <string.h>
#include <limits.h>

constexpr uint32_t FNV_OFFSET = 2166136261u;
constexpr uint32_t FNV_PRIME = 16777619u;

struct HmNode {
    HmNode* next;
    void* value;
    uint32_t hash;                  // sacuvan da se pri rastu ne racuna ponovo
    // iza cvora, u istom bloku, ide kopija kljuca od keySize bajtova
};

struct HashMap {
    HmNode** buckets;
    int      bucketCount;
    int      count;
    int      keySize;
    HmHashFn hash;
};

static uint32_t fnv1a(const void* key, int keySize)
{
    const unsigned char* p = (const unsigned char*)key;
    uint32_t h = FNV_OFFSET;
    for (int i = 0; i < keySize; ++i) {
        h ^= p[i];
        h *= FNV_PRIME;
    }
    return h;
}

static const char* key_of(const HmNode* n)
{
    return (const char*)(n + 1);
}

// Vraca pokazivac na vezu koja pokazuje na trazeni cvor; ako ga nema, vezu koja pokazuje na NULL.
static HmNode** find_link(HashMap* m, const void* key, uint32_t h)
{
    HmNode** link = &m->buckets[h % (uint32_t)m->bucketCount];
    while (*link != NULL) {
        HmNode* n = *link;
        if (n->hash == h && memcmp(key_of(n), key, (size_t)m->keySize) == 0)
            return link;
        link = &n->next;
    }
    return link;
}

// Ako nema memorije za veci niz, mapa ostaje ispravna, samo sa duzim lancima.
static void grow(HashMap* m)
{
    if (m->bucketCount > INT_MAX / 2)
        return;

    int newCount = m->bucketCount * 2;
    HmNode** nb = (HmNode**)calloc((size_t)newCount, sizeof(HmNode*));
    if (nb == NULL)
        return;

    for (int i = 0; i < m->bucketCount; ++i) {
        HmNode* n = m->buckets[i];
        while (n != NULL) {
            HmNode* next = n->next;
            uint32_t idx = n->hash % (uint32_t)newCount;
            n->next = nb[idx];
            nb[idx] = n;
            n = next;
        }
    }
    free(m->buckets);
    m->buckets = nb;
    m->bucketCount = newCount;
}

HashMap* hm_create_with_hash(int keySize, int initialBuckets, HmHashFn hash)
{
    if (keySize <= 0 || initialBuckets <= 0 || hash == NULL)
        return NULL;

    HashMap* m = (HashMap*)calloc(1, sizeof(HashMap));
    if (m == NULL)
        return NULL;

    m->buckets = (HmNode**)calloc((size_t)initialBuckets, sizeof(HmNode*));
    if (m->buckets == NULL) {
        free(m);
        return NULL;
    }
    m->bucketCount = initialBuckets;
    m->keySize = keySize;
    m->hash = hash;
    return m;
}

HashMap* hm_create(int keySize, int initialBuckets)
{
    return hm_create_with_hash(keySize, initialBuckets, fnv1a);
}

void* hm_get(HashMap* m, const void* key)
{
    if (m == NULL || key == NULL)
        return NULL;
    HmNode* n = *find_link(m, key, m->hash(key, m->keySize));
    return n != NULL ? n->value : NULL;
}

bool hm_put(HashMap* m, const void* key, void* value)
{
    if (m == NULL || key == NULL || value == NULL)
        return false;

    uint32_t h = m->hash(key, m->keySize);
    if (*find_link(m, key, h) != NULL)
        return false;                              // postojeci kljuc se ne prepisuje

    HmNode* n = (HmNode*)malloc(sizeof(HmNode) + (size_t)m->keySize);
    if (n == NULL)
        return false;
    n->value = value;
    n->hash = h;
    memcpy((char*)(n + 1), key, (size_t)m->keySize);

    ++m->count;
    if ((long long)m->count > 2LL * m->bucketCount)
        grow(m);

    HmNode** head = &m->buckets[h % (uint32_t)m->bucketCount];
    n->next = *head;
    *head = n;
    return true;
}

void* hm_remove(HashMap* m, const void* key)
{
    if (m == NULL || key == NULL)
        return NULL;

    HmNode** link = find_link(m, key, m->hash(key, m->keySize));
    HmNode* n = *link;
    if (n == NULL)
        return NULL;

    void* value = n->value;
    *link = n->next;
    free(n);
    --m->count;
    return value;
}

int hm_count(const HashMap* m)
{
    return m != NULL ? m->count : 0;
}

void hm_foreach(HashMap* m, void (*fn)(const void* key, void* value, void* ctx), void* ctx)
{
    if (m == NULL || fn == NULL)
        return;
    for (int i = 0; i < m->bucketCount; ++i)
        for (HmNode* n = m->buckets[i]; n != NULL; n = n->next)
            fn(key_of(n), n->value, ctx);
}

void hm_destroy(HashMap* m)
{
    if (m == NULL)
        return;
    for (int i = 0; i < m->bucketCount; ++i) {
        HmNode* n = m->buckets[i];
        while (n != NULL) {
            HmNode* next = n->next;
            free(n);
            n = next;
        }
    }
    free(m->buckets);
    free(m);
}