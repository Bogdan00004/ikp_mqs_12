// test_ring.cpp - testovi za Fifo i Ring
#include <stdlib.h>
#include <string.h>
#include "common.h"
#include "ring_buffer.h"
#include "test_util.h"

// ---------------------------------------------------------------- Fifo

struct Item3 { int a, b, c; };

static void test_fifo_empty()
{
    Fifo* f = fifo_create(sizeof(int), 4);
    CHECK(f != NULL);
    int x = 0;
    CHECK(!fifo_pop_front(f, &x));          // prazan
    CHECK(fifo_count(f) == 0);
    fifo_destroy(f);

    CHECK(fifo_create(0, 4) == NULL);       // los argument
    CHECK(fifo_create(4, 0) == NULL);
}

// Punjenje preko pocetnog kapaciteta cuva redosled.
static void test_fifo_grow()
{
    Fifo* f = fifo_create(sizeof(int), 4);
    int ok = 1;
    for (int i = 0; i < 1000; ++i)
        if (!fifo_push_back(f, &i))
            ok = 0;
    CHECK(ok);
    CHECK(fifo_count(f) == 1000);

    ok = 1;
    for (int i = 0; i < 1000; ++i) {
        int v = -1;
        if (!fifo_pop_front(f, &v) || v != i)
            ok = 0;
    }
    CHECK(ok);
    CHECK(fifo_count(f) == 0);
    fifo_destroy(f);
}

// Prosirivanje kad head nije 0 (stavke su "preko kraja niza").
static void test_fifo_grow_wrapped()
{
    Fifo* f = fifo_create(sizeof(int), 4);
    int v;
    for (v = 0; v < 4; ++v) fifo_push_back(f, &v);      // 0 1 2 3
    int out;
    fifo_pop_front(f, &out);                            // skinuto 0
    fifo_pop_front(f, &out);                            // skinuto 1, head = 2
    for (v = 4; v < 7; ++v) fifo_push_back(f, &v);      // 4 i 5 upadaju na pocetak niza, 6 prosiruje

    int ok = 1;
    for (int expect = 2; expect <= 6; ++expect) {
        if (!fifo_pop_front(f, &out) || out != expect)
            ok = 0;
    }
    CHECK(ok);
    CHECK(!fifo_pop_front(f, &out));
    fifo_destroy(f);
}

// Naizmenicno dodavanje i skidanje preko kraja niza, mnogo puta.
static void test_fifo_wraparound()
{
    Fifo* f = fifo_create(sizeof(int), 8);
    int next = 0, expect = 0, ok = 1;
    for (int round = 0; round < 1000; ++round) {
        for (int k = 0; k < 3; ++k) {
            if (!fifo_push_back(f, &next)) ok = 0;
            ++next;
        }
        for (int k = 0; k < 3; ++k) {
            int v = -1;
            if (!fifo_pop_front(f, &v) || v != expect) ok = 0;
            ++expect;
        }
    }
    CHECK(ok);
    CHECK(fifo_count(f) == 0);
    fifo_destroy(f);
}

// fifo_push_front: stavka ide ispred svih; radi i kad je bafer pun.
static void test_fifo_front()
{
    Fifo* f = fifo_create(sizeof(int), 2);
    int v = 10, out = 0;
    fifo_push_back(f, &v);
    v = 5;  fifo_push_front(f, &v);
    v = 11; fifo_push_back(f, &v);                      // pun na 2, prosiruje se
    int ok = 1;
    int expect[3] = { 5, 10, 11 };
    for (int i = 0; i < 3; ++i)
        if (!fifo_pop_front(f, &out) || out != expect[i]) ok = 0;
    CHECK(ok);
    fifo_destroy(f);

    f = fifo_create(sizeof(int), 2);
    v = 1; fifo_push_back(f, &v);
    v = 2; fifo_push_back(f, &v);                       // pun
    v = 0; CHECK(fifo_push_front(f, &v));               // push_front na punom baferu
    ok = 1;
    for (int i = 0; i < 3; ++i)
        if (!fifo_pop_front(f, &out) || out != i) ok = 0;
    CHECK(ok);
    fifo_destroy(f);
}

// Stavke vece od jednog int-a se kopiraju cele.
static void test_fifo_struct()
{
    Fifo* f = fifo_create(sizeof(Item3), 2);
    int ok = 1;
    for (int i = 0; i < 100; ++i) {
        Item3 it = { i, i * 2, i * 3 };
        if (!fifo_push_back(f, &it)) ok = 0;
    }
    for (int i = 0; i < 100; ++i) {
        Item3 it = { -1, -1, -1 };
        if (!fifo_pop_front(f, &it) || it.a != i || it.b != i * 2 || it.c != i * 3) ok = 0;
    }
    CHECK(ok);
    fifo_destroy(f);
}

// ---------------------------------------------------------------- Ring

// Ceka sve niti; ako ne zavrse u ms, zatvara ringove da se odblokiraju i ceka jos 5 s.
static bool wait_threads(HANDLE* th, int n, DWORD ms, Ring* a, Ring* b)
{
    bool ok = WaitForMultipleObjects(n, th, TRUE, ms) == WAIT_OBJECT_0;
    if (!ok) {
        if (a) ring_close(a);
        if (b) ring_close(b);
        if (WaitForMultipleObjects(n, th, TRUE, 5000) != WAIT_OBJECT_0) {
            printf("  NITI SE NISU ZAVRSILE ni posle ring_close, prekidam testove\n");
            fflush(stdout);
            exit(2);                                    // zaglavljena nit: dalje nema smisla
        }
    }
    for (int i = 0; i < n; ++i)
        CloseHandle(th[i]);
    return ok;
}

static HANDLE spawn(LPTHREAD_START_ROUTINE fn, void* arg)
{
    return CreateThread(NULL, 0, fn, arg, 0, NULL);
}

static void test_ring_basic()
{
    Ring* r = ring_create(sizeof(int), 4, 8);
    CHECK(r != NULL);

    int ok = 1;
    for (int i = 0; i < 8; ++i)                         // do maxItems, bafer se sam prosiri
        if (!ring_push(r, &i)) ok = 0;
    for (int i = 0; i < 8; ++i) {
        int v = -1;
        if (!ring_pop(r, &v) || v != i) ok = 0;
    }
    CHECK(ok);

    int v = 7;
    ring_push(r, &v);
    ring_close(r);
    CHECK(!ring_push(r, &v));                           // posle close
    CHECK(!ring_pop(r, &v));                            // i pop, iako stavka postoji
    ring_destroy(r, NULL);
}

// Jedan proizvodjac i jedan potrosac razmene 1.000.000 stavki pravim redosledom.
struct SeqArgs { Ring* r; int count; int bad; };

static DWORD WINAPI seq_producer(LPVOID p)
{
    SeqArgs* a = (SeqArgs*)p;
    for (int i = 0; i < a->count; ++i)
        if (!ring_push(a->r, &i)) { ++a->bad; break; }
    return 0;
}

static DWORD WINAPI seq_consumer(LPVOID p)
{
    SeqArgs* a = (SeqArgs*)p;
    for (int i = 0; i < a->count; ++i) {
        int v = -1;
        if (!ring_pop(a->r, &v) || v != i) { ++a->bad; break; }
    }
    return 0;
}

static void test_ring_one_to_one()
{
    Ring* r = ring_create(sizeof(int), 16, 1024);
    SeqArgs prod = { r, 1000000, 0 };
    SeqArgs cons = { r, 1000000, 0 };
    HANDLE th[2];
    th[0] = spawn(seq_producer, &prod);
    th[1] = spawn(seq_consumer, &cons);
    CHECK(wait_threads(th, 2, 60000, r, NULL));
    CHECK(prod.bad == 0);
    CHECK(cons.bad == 0);
    ring_destroy(r, NULL);
}

// Sa maxItems = 8 proizvodjac stoji dok potrosac ne skine stavku.
struct BpArgs { Ring* r; int total; volatile LONG pushed; };

static DWORD WINAPI bp_producer(LPVOID p)
{
    BpArgs* a = (BpArgs*)p;
    for (int i = 0; i < a->total; ++i) {
        if (!ring_push(a->r, &i))
            break;
        InterlockedIncrement(&a->pushed);
    }
    return 0;
}

static void test_ring_backpressure()
{
    Ring* r = ring_create(sizeof(int), 2, 8);
    BpArgs a = { r, 20, 0 };
    HANDLE th[1];
    th[0] = spawn(bp_producer, &a);

    Sleep(200);
    CHECK(a.pushed == 8);                               // stao na punom baferu

    int v = -1;
    CHECK(ring_pop(r, &v) && v == 0);
    Sleep(200);
    CHECK(a.pushed == 9);                               // oslobodjeno tacno jedno mesto

    int ok = 1;
    for (int i = 1; i < 20; ++i)
        if (!ring_pop(r, &v) || v != i) ok = 0;
    CHECK(ok);
    CHECK(wait_threads(th, 1, 10000, r, NULL));
    ring_destroy(r, NULL);
}

// ring_close budi i proizvodjaca i potrosaca koji su blokirani.
struct CloseArgs { Ring* r; volatile LONG done; volatile LONG gotFalse; };

static DWORD WINAPI blocked_producer(LPVOID p)
{
    CloseArgs* a = (CloseArgs*)p;
    int v = 99;
    bool ok = ring_push(a->r, &v);
    a->gotFalse = ok ? 0 : 1;
    a->done = 1;
    return 0;
}

static DWORD WINAPI blocked_consumer(LPVOID p)
{
    CloseArgs* a = (CloseArgs*)p;
    int v = 0;
    bool ok = ring_pop(a->r, &v);
    a->gotFalse = ok ? 0 : 1;
    a->done = 1;
    return 0;
}

static void test_ring_close_wakes()
{
    Ring* full = ring_create(sizeof(int), 2, 2);
    Ring* empty = ring_create(sizeof(int), 2, 2);
    int v = 1;
    ring_push(full, &v);
    ring_push(full, &v);                                // pun

    CloseArgs pa = { full, 0, 0 };
    CloseArgs ca = { empty, 0, 0 };
    HANDLE th[2];
    th[0] = spawn(blocked_producer, &pa);
    th[1] = spawn(blocked_consumer, &ca);

    Sleep(150);
    CHECK(pa.done == 0);                                // oba cekaju
    CHECK(ca.done == 0);

    ring_close(full);
    ring_close(empty);
    CHECK(wait_threads(th, 2, 5000, full, empty));
    CHECK(pa.done == 1 && pa.gotFalse == 1);
    CHECK(ca.done == 1 && ca.gotFalse == 1);

    ring_destroy(full, NULL);
    ring_destroy(empty, NULL);
}

// Cetiri proizvodjaca i cetiri potrosaca: nista izgubljeno, nista dupliranog,
// a stavke jednog proizvodjaca kod svakog potrosaca stizu rastucim redosledom.
#define MP_PRODUCERS 4
#define MP_CONSUMERS 4
#define MP_PER       100000

struct MpItem { int producer; int seq; };

static Ring* g_mp;
static volatile LONG g_mpSeen[MP_PRODUCERS * MP_PER];  // koliko puta je stavka stigla
static volatile LONG g_mpConsumed;
static volatile LONG g_mpBad;

static DWORD WINAPI mp_producer(LPVOID p)
{
    int id = *(int*)p;
    for (int seq = 0; seq < MP_PER; ++seq) {
        MpItem it = { id, seq };
        if (!ring_push(g_mp, &it)) { InterlockedIncrement(&g_mpBad); break; }
    }
    return 0;
}

static DWORD WINAPI mp_consumer(LPVOID)
{
    int last[MP_PRODUCERS];
    for (int i = 0; i < MP_PRODUCERS; ++i) last[i] = -1;

    MpItem it;
    while (ring_pop(g_mp, &it)) {
        if (it.producer < 0 || it.producer >= MP_PRODUCERS || it.seq < 0 || it.seq >= MP_PER) {
            InterlockedIncrement(&g_mpBad);
            continue;
        }
        if (it.seq <= last[it.producer])
            InterlockedIncrement(&g_mpBad);             // redosled jednog proizvodjaca narusen
        last[it.producer] = it.seq;
        InterlockedIncrement(&g_mpSeen[it.producer * MP_PER + it.seq]);
        InterlockedIncrement(&g_mpConsumed);
    }
    return 0;
}

static void test_ring_many_to_many()
{
    for (int i = 0; i < MP_PRODUCERS * MP_PER; ++i) g_mpSeen[i] = 0;
    g_mpConsumed = 0;
    g_mpBad = 0;
    g_mp = ring_create(sizeof(MpItem), 8, 64);

    int ids[MP_PRODUCERS];
    HANDLE prods[MP_PRODUCERS], conss[MP_CONSUMERS];
    for (int i = 0; i < MP_CONSUMERS; ++i) conss[i] = spawn(mp_consumer, NULL);
    for (int i = 0; i < MP_PRODUCERS; ++i) { ids[i] = i; prods[i] = spawn(mp_producer, &ids[i]); }

    const int total = MP_PRODUCERS * MP_PER;
    CHECK(wait_threads(prods, MP_PRODUCERS, 60000, g_mp, NULL));
    for (int t = 0; t < 3000 && g_mpConsumed < total; ++t)
        Sleep(10);                                      // potrosaci jos skidaju poslednje stavke
    CHECK(g_mpConsumed == total);

    ring_close(g_mp);                                   // budi potrosace koji cekaju
    CHECK(wait_threads(conss, MP_CONSUMERS, 10000, g_mp, NULL));

    int notOnce = 0;
    for (int i = 0; i < total; ++i)
        if (g_mpSeen[i] != 1) ++notOnce;
    CHECK(notOnce == 0);                                // nijedna izgubljena, nijedna duplirana
    CHECK(g_mpBad == 0);

    ring_destroy(g_mp, NULL);
    g_mp = NULL;
}

// ring_destroy zove drop za svaku stavku koja je ostala.
static int g_dropped;

static void drop_item(void* item)
{
    void* ptr;
    memcpy(&ptr, item, sizeof(ptr));
    free(ptr);
    ++g_dropped;
}

static void test_ring_destroy_drop()
{
    Ring* r = ring_create(sizeof(void*), 4, 16);
    for (int i = 0; i < 5; ++i) {
        void* m = malloc(16);
        ring_push(r, &m);
    }
    g_dropped = 0;
    ring_destroy(r, drop_item);
    CHECK(g_dropped == 5);
}

void test_ring()
{
    test_fifo_empty();
    test_fifo_grow();
    test_fifo_grow_wrapped();
    test_fifo_wraparound();
    test_fifo_front();
    test_fifo_struct();

    test_ring_basic();
    test_ring_one_to_one();
    test_ring_backpressure();
    test_ring_close_wakes();
    test_ring_many_to_many();
    test_ring_destroy_drop();
}