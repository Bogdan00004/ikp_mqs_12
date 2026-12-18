// test_dlq.cpp - testovi za DLQ (red neisporucenih poruka)
#include "common.h"
#include "buffer_pool.h"
#include "dlq.h"
#include "test_util.h"

constexpr int POOL_SIZE = 1024;
constexpr int MANY = 10000;          // ukupno stavki u testu sa dva procesa
constexpr int GONE_CONN = 99;        // proces koji se "odjavio" u testu provere klijenta

static bool client_exists(int connId)
{
    return connId != GONE_CONN;
}

//  add, has, take, remove

static void test_dlq_basic()
{
    int baseFree = pool_free_count();
    MsgBlock* b = pool_acquire();
    CHECK(b != NULL);
    if (b == NULL)
        return;

    CHECK(dlq_count() == 0);
    CHECK(!dlq_has(1, 5, 100));
    CHECK(dlq_add(1, 5, 100, b));
    CHECK(!dlq_add(1, 5, 100, b));             // ista poruka dva puta
    CHECK(dlq_add(2, 5, 100, b));              // isti par u drugom redu je druga stavka
    CHECK(dlq_count() == 2);
    CHECK(b->refs == 3);                       // test + dve stavke
    CHECK(dlq_has(1, 5, 100));
    CHECK(!dlq_has(1, 6, 100));                // drugi proces
    CHECK(!dlq_has(3, 5, 100));                // red bez stavki

    CHECK(!dlq_add(1, GONE_CONN, 1, b));       // procesa nema: nista se ne upisuje
    CHECK(b->refs == 3);
    CHECK(!dlq_add(1, 5, 1, NULL));

    MsgBlock* got = NULL;
    CHECK(!dlq_take(1, 5, 101, &got));         // ne postoji
    CHECK(got == NULL);
    CHECK(dlq_take(1, 5, 100, &got));
    CHECK(got == b);
    CHECK(b->refs == 3);                       // referenca je presla na pozivaoca
    block_release(got);
    CHECK(!dlq_has(1, 5, 100));
    CHECK(!dlq_take(1, 5, 100, &got));         // drugi put nema

    CHECK(dlq_remove(2, 5, 100));
    CHECK(!dlq_remove(2, 5, 100));
    CHECK(b->refs == 1);
    CHECK(dlq_count() == 0);

    block_release(b);
    CHECK(pool_free_count() == baseFree);
}

//  10.000 stavki od dva procesa u istom redu

static void test_dlq_two_clients()
{
    int baseFree = pool_free_count();
    MsgBlock* blocks[2] = { pool_acquire(), pool_acquire() };
    CHECK(blocks[0] != NULL && blocks[1] != NULL);
    if (blocks[0] == NULL || blocks[1] == NULL)
        return;

    // Naizmenicno: parni messageId od procesa 1, neparni od procesa 2.
    int added = 0;
    for (int i = 0; i < MANY; ++i)
        if (dlq_add(7, 1 + (i & 1), i, blocks[i & 1]))
            ++added;
    CHECK(added == MANY);
    CHECK(dlq_count() == MANY);

    DeadSnapshot* s1 = dlq_snapshot(7, 1);
    DeadSnapshot* s2 = dlq_snapshot(7, 2);
    CHECK(s1 != NULL && s2 != NULL);
    if (s1 != NULL && s2 != NULL) {
        CHECK(s1->count == MANY / 2);
        CHECK(s2->count == MANY / 2);
        bool order1 = true, order2 = true;
        for (int i = 0; i < s1->count; ++i)
            if (s1->items[i].messageId != 2 * i || s1->items[i].block != blocks[0])
                order1 = false;
        for (int i = 0; i < s2->count; ++i)
            if (s2->items[i].messageId != 2 * i + 1 || s2->items[i].block != blocks[1])
                order2 = false;
        CHECK(order1);                         // samo poruke procesa 1, po redosledu
        CHECK(order2);
        CHECK(dlq_count() == MANY);            // snapshot ne vadi poruke
    }
    dead_snapshot_release(s1);
    dead_snapshot_release(s2);

    DeadSnapshot* empty = dlq_snapshot(7, 3);  // proces bez poruka
    CHECK(empty != NULL && empty->count == 0);
    dead_snapshot_release(empty);
    empty = dlq_snapshot(8, 1);                // red bez poruka
    CHECK(empty != NULL && empty->count == 0);
    dead_snapshot_release(empty);

    // Take iz sredine, pa snapshot cuva redosled bez izvadjene.
    MsgBlock* got = NULL;
    CHECK(dlq_take(7, 1, 4000, &got));
    if (got != NULL)
        block_release(got);
    s1 = dlq_snapshot(7, 1);
    CHECK(s1 != NULL && s1->count == MANY / 2 - 1);
    if (s1 != NULL && s1->count == MANY / 2 - 1)
        CHECK(s1->items[1999].messageId == 3998 && s1->items[2000].messageId == 4002);
    dead_snapshot_release(s1);

    // Purge procesa 1 ne dira proces 2.
    CHECK(dlq_purge_client(1) == MANY / 2 - 1);
    CHECK(dlq_purge_client(1) == 0);
    CHECK(dlq_count() == MANY / 2);
    CHECK(blocks[0]->refs == 1);
    CHECK(dlq_has(7, 2, 1));
    CHECK(!dlq_has(7, 1, 0));

    // Purge kroz vise redova.
    CHECK(dlq_add(8, 2, 1, blocks[1]));
    CHECK(dlq_add(9, 2, 1, blocks[1]));
    CHECK(dlq_add(9, 3, 1, blocks[1]));
    CHECK(dlq_purge_client(2) == MANY / 2 + 2);
    CHECK(dlq_count() == 1);
    CHECK(dlq_remove(9, 3, 1));
    CHECK(dlq_count() == 0);
    CHECK(blocks[1]->refs == 1);

    block_release(blocks[0]);
    block_release(blocks[1]);
    CHECK(pool_free_count() == baseFree);
}

//  jedna nit dodaje, druga pravi snapshot

struct SnapArgs {
    volatile LONG stop;
    int           snapshots;
    bool          ordered;      // svaki snapshot je rastuci i bez rupa od pocetka
};

static DWORD WINAPI snap_worker(LPVOID p)
{
    SnapArgs* a = (SnapArgs*)p;
    while (!a->stop) {
        DeadSnapshot* s = dlq_snapshot(20, 1);
        if (s != NULL) {
            for (int i = 0; i < s->count; ++i)
                if (s->items[i].messageId != i || s->items[i].block == NULL)
                    a->ordered = false;
            ++a->snapshots;
            dead_snapshot_release(s);
        }
    }
    return 0;
}

static void test_dlq_concurrent()
{
    int baseFree = pool_free_count();
    MsgBlock* b = pool_acquire();
    CHECK(b != NULL);
    if (b == NULL)
        return;

    SnapArgs a = { 0, 0, true };
    HANDLE h = CreateThread(NULL, 0, snap_worker, &a, 0, NULL);
    CHECK(h != NULL);

    int added = 0;
    for (int i = 0; i < MANY; ++i)
        if (dlq_add(20, 1, i, b))
            ++added;
    InterlockedExchange(&a.stop, 1);
    if (h != NULL) {
        CHECK(WaitForSingleObject(h, 30000) == WAIT_OBJECT_0);
        CloseHandle(h);
    }

    CHECK(added == MANY);
    CHECK(a.ordered);
    CHECK(a.snapshots > 0);
    CHECK(b->refs == MANY + 1);                // svi snapshoti su vratili reference
    CHECK(dlq_purge_client(1) == MANY);
    CHECK(b->refs == 1);
    block_release(b);
    CHECK(pool_free_count() == baseFree);
}

//  destroy sa preostalim stavkama

static void test_dlq_destroy_with_items()
{
    MsgBlock* b = pool_acquire();
    CHECK(b != NULL);
    if (b == NULL)
        return;
    CHECK(dlq_add(30, 1, 1, b));
    CHECK(dlq_add(31, 2, 2, b));
    block_release(b);                          // ostaju samo reference DLQ-a

    dlq_destroy();                             // oslobadja i blokove
    CHECK(pool_free_count() == POOL_SIZE);
    CHECK(dlq_init(client_exists));
    CHECK(dlq_count() == 0);
}

void test_dlq()
{
    if (!pool_init(POOL_SIZE)) {
        CHECK(false);
        return;
    }
    CHECK(dlq_init(client_exists));

    test_dlq_basic();
    test_dlq_two_clients();
    test_dlq_concurrent();
    test_dlq_destroy_with_items();

    dlq_destroy();
    CHECK(pool_free_count() == POOL_SIZE);
    pool_destroy();
}
