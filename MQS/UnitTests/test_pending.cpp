// test_pending.cpp - testovi za Pending (poruke koje cekaju potvrdu)
#include "common.h"
#include "buffer_pool.h"
#include "pending.h"
#include "test_util.h"

constexpr int POOL_SIZE = 1024;
constexpr int THREADS = 8;
constexpr int PER_THREAD = 10000;

static PendingKey key(int connId, int queueId, int messageId)
{
    PendingKey k = { connId, queueId, messageId };
    return k;
}

// Ceka dok rok prvog cvora ne prodje (najvise 2 s).
static void wait_first_deadline()
{
    ULONGLONG d = pending_next_deadline();
    ULONGLONG stop = GetTickCount64() + 2000;
    while (d != 0 && GetTickCount64() <= d && GetTickCount64() < stop)
        Sleep(5);
}

// Zove pending_expire dok ne dobije bar jednu akciju (najvise 2 s).
static int expire_one(PendingAction* a)
{
    ULONGLONG stop = GetTickCount64() + 2000;
    for (;;) {
        wait_first_deadline();
        int n = pending_expire(a, 1);
        if (n > 0 || GetTickCount64() >= stop)
            return n;
    }
}

//  add, arm, remove

static void test_pd_basic()
{
    int baseFree = pool_free_count();
    MsgBlock* b = pool_acquire();
    CHECK(b != NULL);
    if (b == NULL)
        return;

    PendingKey k = key(1, 10, 100);
    CHECK(!pending_has(&k));
    CHECK(!pending_arm(&k, 1));                 // nema je
    CHECK(pending_add(&k, b, false));
    CHECK(!pending_add(&k, b, false));          // isti kljuc dva puta
    CHECK(pending_has(&k));
    CHECK(pending_count() == 1);
    CHECK(b->refs == 2);                        // test + Pending

    CHECK(pending_exists(&k, 1));
    CHECK(!pending_exists(&k, 2));
    CHECK(pending_next_deadline() == 0);        // bez roka dok se ne posalje
    CHECK(!pending_arm(&k, 2));                 // pogresan broj slanja
    CHECK(pending_next_deadline() == 0);
    ULONGLONG before = GetTickCount64();
    CHECK(pending_arm(&k, 1));
    ULONGLONG d = pending_next_deadline();
    CHECK(d >= before + (ULONGLONG)g_cfg.T_ms);
    CHECK(d <= GetTickCount64() + (ULONGLONG)g_cfg.T_ms);
    CHECK(WaitForSingleObject(pending_timer_event(), 0) == WAIT_OBJECT_0);   // rok je postao prvi

    PendingKey other = key(1, 10, 101);         // drugi kljuc, isti proces i red
    CHECK(!pending_has(&other));
    CHECK(!pending_remove(&other));

    CHECK(pending_remove(&k));
    CHECK(!pending_remove(&k));
    CHECK(!pending_has(&k));
    CHECK(!pending_arm(&k, 1));                 // obrisana poruka
    CHECK(pending_count() == 0);
    CHECK(pending_next_deadline() == 0);
    CHECK(b->refs == 1);

    // Isti messageId od dva procesa i u dva reda su razlicite poruke.
    PendingKey k1 = key(1, 10, 5), k2 = key(2, 10, 5), k3 = key(1, 11, 5);
    CHECK(pending_add(&k1, b, true));
    CHECK(pending_add(&k2, b, true));
    CHECK(pending_add(&k3, b, false));
    CHECK(pending_count() == 3);
    CHECK(pending_remove(&k2));
    CHECK(pending_has(&k1) && pending_has(&k3));
    CHECK(pending_remove(&k1) && pending_remove(&k3));

    CHECK(!pending_add(NULL, b, false));
    CHECK(!pending_add(&k, NULL, false));
    block_release(b);
    CHECK(pool_free_count() == baseFree);
}

//  udaljena poruka: RESEND 2, 3, 4 pa TO_DLQ

static void test_pd_remote_cycle()
{
    int baseFree = pool_free_count();
    MsgBlock* b = pool_acquire();
    CHECK(b != NULL);
    if (b == NULL)
        return;
    PendingKey k = key(3, 20, 7);
    CHECK(pending_add(&k, b, false));
    block_release(b);                           // ostaje samo referenca Pending-a
    CHECK(pending_arm(&k, 1));

    PendingAction a = {};
    for (int sendNo = 2; sendNo <= MAX_SENDS; ++sendNo) {
        CHECK(expire_one(&a) == 1);
        CHECK(a.kind == PA_RESEND);
        CHECK(a.sendNo == sendNo);
        CHECK(a.key.connId == 3 && a.key.queueId == 20 && a.key.messageId == 7);
        CHECK(a.block == b);
        CHECK(pending_next_deadline() == 0);    // rok ceka slanje
        CHECK(pending_exists(&k, sendNo));
        CHECK(!pending_exists(&k, sendNo - 1)); // staro slanje vise ne vazi
        CHECK(!pending_arm(&k, sendNo - 1));
        block_release(a.block);                 // "TS je poslao"
        CHECK(pending_arm(&k, sendNo));
    }

    CHECK(expire_one(&a) == 1);
    CHECK(a.kind == PA_TO_DLQ);
    CHECK(a.block == b);
    CHECK(!pending_has(&k));
    CHECK(pending_count() == 0);
    CHECK(pending_next_deadline() == 0);
    block_release(a.block);                     // referenca je presla na pozivaoca
    CHECK(pool_free_count() == baseFree);
}

//  lokalna poruka: akcija tek posle 4. isteka

static void test_pd_local_cycle()
{
    int baseFree = pool_free_count();
    MsgBlock* b = pool_acquire();
    CHECK(b != NULL);
    if (b == NULL)
        return;
    PendingKey k = key(4, 30, 9);
    CHECK(pending_add(&k, b, true));
    block_release(b);
    CHECK(pending_arm(&k, 1));

    PendingAction a = {};
    ULONGLONG start = GetTickCount64();
    for (int i = 1; i < MAX_SENDS; ++i) {
        wait_first_deadline();
        CHECK(pending_expire(&a, 1) == 0);      // bez akcije, samo novi rok
        CHECK(pending_has(&k));
        CHECK(pending_next_deadline() != 0);
    }
    CHECK(expire_one(&a) == 1);
    CHECK(a.kind == PA_TO_DLQ);
    CHECK(a.key.messageId == 9);
    CHECK(GetTickCount64() - start >= (ULONGLONG)(MAX_SENDS * g_cfg.T_ms) - 20);   // GetTickCount64 ima korak ~16 ms
    CHECK(!pending_has(&k));
    block_release(a.block);
    CHECK(pool_free_count() == baseFree);
}

//  vise poruka: redosled isteka, max akcija i odjava procesa

static void test_pd_many()
{
    int baseFree = pool_free_count();
    MsgBlock* b = pool_acquire();
    CHECK(b != NULL);
    if (b == NULL)
        return;

    for (int i = 0; i < 100; ++i) {
        PendingKey k = key(1 + i % 2, 40, i);   // dva procesa
        CHECK(pending_add(&k, b, false));
        CHECK(pending_arm(&k, 1));
    }
    CHECK(pending_count() == 100);
    CHECK(pending_remove_client(2) == 50);
    CHECK(pending_remove_client(2) == 0);
    CHECK(pending_remove_client(99) == 0);
    CHECK(pending_count() == 50);

    Sleep((DWORD)g_cfg.T_ms + 40);
    PendingAction a[64];
    int n = pending_expire(a, 16);              // najvise koliko staje
    CHECK(n == 16);
    bool ordered = true;
    for (int i = 0; i < n; ++i) {
        if (a[i].kind != PA_RESEND || a[i].key.connId != 1 || a[i].key.messageId != 2 * i)
            ordered = false;                    // isticu redom kojim su postavljeni
        block_release(a[i].block);
    }
    CHECK(ordered);
    n = pending_expire(a, 64);
    CHECK(n == 34);
    for (int i = 0; i < n; ++i)
        block_release(a[i].block);
    CHECK(pending_next_deadline() == 0);
    CHECK(pending_expire(a, 64) == 0);

    CHECK(pending_remove_client(1) == 50);
    CHECK(pending_count() == 0);
    block_release(b);
    CHECK(pool_free_count() == baseFree);
}

//  osam niti: add, arm, remove

struct ThreadArg { int connId; int failures; };

static DWORD WINAPI worker(LPVOID p)
{
    ThreadArg* t = (ThreadArg*)p;
    for (int i = 0; i < PER_THREAD; ++i) {
        MsgBlock* b = pool_acquire();
        if (b == NULL) { ++t->failures; continue; }
        PendingKey k = key(t->connId, i % 5, i);
        if (!pending_add(&k, b, (i & 1) != 0)) ++t->failures;
        block_release(b);
        if (!pending_arm(&k, 1)) ++t->failures;
        if (!pending_exists(&k, 1)) ++t->failures;
        if (i % 3 == 0 && !pending_arm(&k, 1)) ++t->failures;     // ponovni rok za istu poruku
        if (!pending_remove(&k)) ++t->failures;
        if (pending_has(&k)) ++t->failures;
    }
    return 0;
}

static void test_pd_threads()
{
    int baseFree = pool_free_count();
    HANDLE h[THREADS];
    ThreadArg args[THREADS];
    for (int i = 0; i < THREADS; ++i) {
        args[i].connId = 100 + i;
        args[i].failures = 0;
        h[i] = CreateThread(NULL, 0, worker, &args[i], 0, NULL);
    }
    CHECK(WaitForMultipleObjects(THREADS, h, TRUE, 60000) == WAIT_OBJECT_0);
    int failures = 0;
    for (int i = 0; i < THREADS; ++i) {
        failures += args[i].failures;
        CloseHandle(h[i]);
    }
    CHECK(failures == 0);
    CHECK(pending_count() == 0);
    CHECK(pending_next_deadline() == 0);
    CHECK(pool_free_count() == baseFree);
}

//  gasenje sa porukama koje su ostale

static void test_pd_destroy_with_items()
{
    MsgBlock* b = pool_acquire();
    CHECK(b != NULL);
    if (b == NULL)
        return;
    for (int i = 0; i < 10; ++i) {
        PendingKey k = key(7, 1, i);
        pending_add(&k, b, false);
        if (i % 2 == 0)
            pending_arm(&k, 1);
    }
    block_release(b);
    CHECK(pending_count() == 10);
    pending_destroy();                          // oslobadja i blokove
    CHECK(pool_free_count() == POOL_SIZE);
    CHECK(pending_init());
}

void test_pending()
{
    int savedT = g_cfg.T_ms;
    g_cfg.T_ms = 50;
    if (!pool_init(POOL_SIZE)) {
        CHECK(false);
        return;
    }
    CHECK(pending_init());

    test_pd_basic();
    test_pd_remote_cycle();
    test_pd_local_cycle();
    test_pd_many();
    test_pd_threads();
    test_pd_destroy_with_items();

    pending_destroy();
    CHECK(pool_free_count() == POOL_SIZE);
    pool_destroy();
    g_cfg.T_ms = savedT;
}
