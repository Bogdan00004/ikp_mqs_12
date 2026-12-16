// test_hashmap.cpp - testovi za HashMapu
#include <stdlib.h>
#include <string.h>
#include "common.h"
#include "hash_map.h"
#include "test_util.h"

#if defined(_MSC_VER) && defined(_DEBUG)
#include <crtdbg.h>
#define HM_CRT_CHECK                    // debug hip Windowsa moze da prebroji zauzete blokove
#endif

struct Key3 { int connId; int queueId; int messageId; };      // oblik kljuca u Pending-u

constexpr int N = 100000;

static int g_vals[N];                   // vrednosti u mapi pokazuju u ovaj niz

static Key3 make_key(int i)
{
    Key3 k = { i, i % 97, i * 3 + 1 };
    return k;
}

static int index_of(const void* value)
{
    return (int)((const int*)value - g_vals);
}

static uint32_t hash_zero(const void*, int)
{
    return 0;                           // svi kljucevi u istom bucket-u
}

static uint32_t hash_few(const void* key, int)
{
    return (uint32_t)(((const Key3*)key)->connId % 3);     // tri duga lanca
}

//  osnovne operacije

static void test_hm_basic()
{
    CHECK(hm_create(0, 8) == NULL);
    CHECK(hm_create(-4, 8) == NULL);
    CHECK(hm_create(4, 0) == NULL);
    CHECK(hm_create_with_hash(4, 8, NULL) == NULL);

    int k1 = 10, k2 = 20, k3 = 30;
    int a = 1, b = 2;
    HashMap* m = hm_create((int)sizeof(int), 8);
    CHECK(m != NULL);
    CHECK(hm_count(m) == 0);
    CHECK(hm_get(m, &k1) == NULL);
    CHECK(hm_remove(m, &k1) == NULL);

    CHECK(hm_put(m, &k1, &a));
    CHECK(hm_get(m, &k1) == &a);
    CHECK(hm_count(m) == 1);
    CHECK(!hm_put(m, &k1, &b));                     // postojeci kljuc se ne prepisuje
    CHECK(hm_get(m, &k1) == &a);
    CHECK(hm_count(m) == 1);

    CHECK(hm_put(m, &k2, &b));
    CHECK(hm_count(m) == 2);
    CHECK(!hm_put(m, &k3, NULL));                   // NULL nije dozvoljena vrednost
    CHECK(hm_get(m, &k3) == NULL);
    CHECK(hm_count(m) == 2);

    CHECK(hm_remove(m, &k1) == &a);
    CHECK(hm_get(m, &k1) == NULL);
    CHECK(hm_get(m, &k2) == &b);
    CHECK(hm_remove(m, &k1) == NULL);               // drugi put ga vise nema
    CHECK(hm_count(m) == 1);
    CHECK(hm_put(m, &k1, &b));                      // obrisan kljuc moze ponovo
    CHECK(hm_get(m, &k1) == &b);

    // Mapa cuva kopiju kljuca: izmena originala ne menja sta je upisano.
    int key = 77;
    CHECK(hm_put(m, &key, &a));
    key = 78;
    int probe = 77;
    CHECK(hm_get(m, &probe) == &a);
    CHECK(hm_get(m, &key) == NULL);
    hm_destroy(m);

    hm_destroy(NULL);
    CHECK(hm_get(NULL, &k1) == NULL);
    CHECK(!hm_put(NULL, &k1, &a));
    CHECK(hm_remove(NULL, &k1) == NULL);
    CHECK(hm_count(NULL) == 0);
    hm_foreach(NULL, NULL, NULL);
}

//  velika mapa i rast

struct ForeachCtx {
    int  visited;
    int  wrong;
    char seen[N];
};

static void count_visit(const void* key, void* value, void* ctx)
{
    ForeachCtx* c = (ForeachCtx*)ctx;
    int idx = index_of(value);
    const Key3* k = (const Key3*)key;
    if (idx < 0 || idx >= N || k->connId != idx || c->seen[idx])
        ++c->wrong;
    else
        c->seen[idx] = 1;
    ++c->visited;
}

static void test_hm_large()
{
    DWORD t0 = GetTickCount();
    HashMap* m = hm_create((int)sizeof(Key3), 1);   // pocinje sa jednim bucket-om, pa mora da raste
    CHECK(m != NULL);

    int badPut = 0;
    for (int i = 0; i < N; ++i) {
        Key3 k = make_key(i);
        if (!hm_put(m, &k, &g_vals[i]))
            ++badPut;
    }
    CHECK(badPut == 0);
    CHECK(hm_count(m) == N);

    int missing = 0;
    for (int i = 0; i < N; ++i) {
        Key3 k = make_key(i);
        if (hm_get(m, &k) != &g_vals[i])
            ++missing;
    }
    CHECK(missing == 0);

    int badRemove = 0;
    for (int i = 0; i < N; i += 2) {                // svaki drugi
        Key3 k = make_key(i);
        if (hm_remove(m, &k) != &g_vals[i])
            ++badRemove;
    }
    CHECK(badRemove == 0);
    CHECK(hm_count(m) == N / 2);

    int wrongState = 0;
    for (int i = 0; i < N; ++i) {
        Key3 k = make_key(i);
        void* v = hm_get(m, &k);
        if (i % 2 == 0 ? v != NULL : v != &g_vals[i])
            ++wrongState;
    }
    CHECK(wrongState == 0);                         // neparni su tu, parnih nema

    ForeachCtx* ctx = (ForeachCtx*)calloc(1, sizeof(ForeachCtx));
    CHECK(ctx != NULL);
    if (ctx != NULL) {
        hm_foreach(m, count_visit, ctx);
        CHECK(ctx->visited == N / 2);
        CHECK(ctx->wrong == 0);
        int onlyOdd = 1;
        for (int i = 0; i < N; ++i)
            if (ctx->seen[i] != (i % 2 == 1 ? 1 : 0))
                onlyOdd = 0;
        CHECK(onlyOdd);                             // svaki neparni tacno jednom, parni nikad
        free(ctx);
    }

    int badReput = 0;
    for (int i = 0; i < N; i += 2) {
        Key3 k = make_key(i);
        if (!hm_put(m, &k, &g_vals[i]))
            ++badReput;
    }
    CHECK(badReput == 0);
    CHECK(hm_count(m) == N);

    int allThere = 1;
    for (int i = 0; i < N; ++i) {
        Key3 k = make_key(i);
        if (hm_get(m, &k) != &g_vals[i])
            allThere = 0;
    }
    CHECK(allThere);

    int removedAll = 1;
    for (int i = 0; i < N; ++i) {
        Key3 k = make_key(i);
        if (hm_remove(m, &k) != &g_vals[i])
            removedAll = 0;
    }
    CHECK(removedAll);
    CHECK(hm_count(m) == 0);
    hm_destroy(m);

    CHECK(GetTickCount() - t0 < 5000);              // bez rasta bi lanci imali desetine hiljada cvorova
}

//  kolizije

static void test_hm_collisions_with(HmHashFn fn)
{
    constexpr int C = 3000;
    HashMap* m = hm_create_with_hash((int)sizeof(Key3), 8, fn);
    CHECK(m != NULL);

    int badPut = 0;
    for (int i = 0; i < C; ++i) {
        Key3 k = make_key(i);
        if (!hm_put(m, &k, &g_vals[i]))
            ++badPut;
    }
    CHECK(badPut == 0);
    CHECK(hm_count(m) == C);

    int wrong = 0;
    for (int i = 0; i < C; ++i) {
        Key3 k = make_key(i);
        if (hm_get(m, &k) != &g_vals[i])
            ++wrong;
    }
    CHECK(wrong == 0);                              // isti hash, a svaki kljuc daje svoju vrednost

    // Brisanje sa pocetka, sredine i kraja lanca.
    int badRemove = 0;
    int order[3] = { 0, C - 1, C / 2 };             // prvi upisan (kraj lanca), poslednji (pocetak), sredina
    for (int j = 0; j < 3; ++j) {
        Key3 k = make_key(order[j]);
        if (hm_remove(m, &k) != &g_vals[order[j]])
            ++badRemove;
        if (hm_get(m, &k) != NULL)
            ++badRemove;
    }
    CHECK(badRemove == 0);
    CHECK(hm_count(m) == C - 3);

    int stillThere = 1;
    for (int i = 0; i < C; ++i) {
        Key3 k = make_key(i);
        bool removed = i == order[0] || i == order[1] || i == order[2];
        if (removed ? hm_get(m, &k) != NULL : hm_get(m, &k) != &g_vals[i])
            stillThere = 0;
    }
    CHECK(stillThere);

    for (int i = 1; i < C - 1; i += 2) {            // obrisi jos svaki drugi
        Key3 k = make_key(i);
        hm_remove(m, &k);
    }
    ForeachCtx* ctx = (ForeachCtx*)calloc(1, sizeof(ForeachCtx));
    CHECK(ctx != NULL);
    if (ctx != NULL) {
        hm_foreach(m, count_visit, ctx);
        CHECK(ctx->visited == hm_count(m));
        CHECK(ctx->wrong == 0);
        free(ctx);
    }
    hm_destroy(m);
}

static void test_hm_collisions()
{
    test_hm_collisions_with(hash_zero);
    test_hm_collisions_with(hash_few);

    // Kljucevi koji se razlikuju samo u poslednjem polju, uz isti hash.
    HashMap* m = hm_create_with_hash((int)sizeof(Key3), 4, hash_zero);
    Key3 a = { 1, 2, 3 }, b = { 1, 2, 4 }, c = { 0, 2, 3 };
    CHECK(hm_put(m, &a, &g_vals[0]));
    CHECK(hm_put(m, &b, &g_vals[1]));
    CHECK(hm_put(m, &c, &g_vals[2]));
    CHECK(hm_get(m, &a) == &g_vals[0]);
    CHECK(hm_get(m, &b) == &g_vals[1]);
    CHECK(hm_get(m, &c) == &g_vals[2]);
    Key3 d = { 1, 3, 3 };
    CHECK(hm_get(m, &d) == NULL);
    hm_destroy(m);
}

//  razlicite velicine kljuca

static void test_hm_key_sizes()
{
    // Kljuc sa nulama: poredi se ceo blok bajtova, ne do prve nule.
    int one[1] = { 0 };
    HashMap* m1 = hm_create((int)sizeof(one), 4);
    CHECK(hm_put(m1, one, &g_vals[0]));
    CHECK(hm_get(m1, one) == &g_vals[0]);
    int other[1] = { 1 };
    CHECK(hm_get(m1, other) == NULL);
    hm_destroy(m1);

    int two[2] = { 0, 0 };
    HashMap* m2 = hm_create((int)sizeof(two), 4);
    int two2[2] = { 0, 5 };
    CHECK(hm_put(m2, two, &g_vals[1]));
    CHECK(hm_put(m2, two2, &g_vals[2]));
    CHECK(hm_get(m2, two) == &g_vals[1]);
    CHECK(hm_get(m2, two2) == &g_vals[2]);
    hm_destroy(m2);

    // Kljucevi koji se razlikuju samo u prvom ili samo u poslednjem bajtu, uz isti hash.
    HashMap* mb = hm_create_with_hash((int)sizeof(Key3), 4, hash_zero);
    Key3 lo = { 1, 2, 3 };
    Key3 first = lo, last = lo;
    unsigned char* pf = (unsigned char*)&first;
    unsigned char* pl = (unsigned char*)&last;
    pf[0] = (unsigned char)(pf[0] ^ 1);
    pl[sizeof(Key3) - 1] = (unsigned char)(pl[sizeof(Key3) - 1] ^ 1);
    CHECK(hm_put(mb, &lo, &g_vals[7]));
    CHECK(hm_put(mb, &first, &g_vals[8]));
    CHECK(hm_put(mb, &last, &g_vals[9]));
    CHECK(hm_count(mb) == 3);
    CHECK(hm_get(mb, &lo) == &g_vals[7]);
    CHECK(hm_get(mb, &first) == &g_vals[8]);
    CHECK(hm_get(mb, &last) == &g_vals[9]);
    hm_destroy(mb);

    int four[4] = { 0, 0, 0, 1 };
    int four2[4] = { 0, 0, 0, 2 };
    int four3[4] = { 1, 0, 0, 1 };
    HashMap* m4 = hm_create((int)sizeof(four), 4);
    CHECK(hm_put(m4, four, &g_vals[3]));
    CHECK(hm_put(m4, four2, &g_vals[4]));
    CHECK(hm_put(m4, four3, &g_vals[5]));
    CHECK(!hm_put(m4, four2, &g_vals[6]));
    CHECK(hm_get(m4, four) == &g_vals[3]);
    CHECK(hm_get(m4, four2) == &g_vals[4]);
    CHECK(hm_get(m4, four3) == &g_vals[5]);
    CHECK(hm_count(m4) == 3);
    hm_destroy(m4);
}

//  curenje

static void test_hm_no_leaks()
{
#ifdef HM_CRT_CHECK
    _CrtMemState before, after, diff;
    _CrtMemCheckpoint(&before);
#endif
    for (int round = 0; round < 3; ++round) {
        HashMap* m = hm_create((int)sizeof(Key3), 2);
        for (int i = 0; i < 5000; ++i) {
            Key3 k = make_key(i);
            hm_put(m, &k, &g_vals[i]);
        }
        for (int i = 0; i < 5000; i += 3) {
            Key3 k = make_key(i);
            hm_remove(m, &k);
        }
        hm_destroy(m);                      // preostali cvorovi se oslobadjaju ovde
    }
#ifdef HM_CRT_CHECK
    _CrtMemCheckpoint(&after);
    CHECK(!_CrtMemDifference(&diff, &before, &after));
#endif
}

void test_hashmap()
{
    for (int i = 0; i < N; ++i)
        g_vals[i] = i;

    test_hm_basic();
    test_hm_large();
    test_hm_collisions();
    test_hm_key_sizes();
    test_hm_no_leaks();
}