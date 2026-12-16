// test_pool.cpp - testovi za buffer pool 
#include <stdlib.h>
#include "common.h"
#include "buffer_pool.h"
#include "test_util.h"

// Uzme sve blokove, proveri da su svi razliciti, vrati ih; ponovi dva puta.
static void test_take_all_blocks()
{
    CHECK(pool_init(POOL_BLOCKS));
    CHECK(pool_free_count() == POOL_BLOCKS);

    MsgBlock** held = (MsgBlock**)malloc(sizeof(MsgBlock*) * POOL_BLOCKS);
    CHECK(held != NULL);

    for (int round = 0; round < 2; ++round) {
        int taken = 0;
        for (int i = 0; i < POOL_BLOCKS; ++i) {
            held[i] = pool_acquire();
            if (held[i] == NULL)
                break;
            held[i]->size = i;              // oznaka: ako se dva bloka poklope, jedna oznaka nestaje
            ++taken;
        }
        CHECK(taken == POOL_BLOCKS);
        CHECK(pool_acquire() == NULL);      // 16.385. blok ne postoji
        CHECK(pool_free_count() == 0);

        int ok = 1;
        for (int i = 0; i < taken; ++i)
            if (held[i]->size != i || held[i]->refs != 1)
                ok = 0;
        CHECK(ok);                          // svi blokovi su razliciti

        for (int i = 0; i < taken; ++i)
            block_release(held[i]);
        CHECK(pool_free_count() == POOL_BLOCKS);
    }

    free(held);
    pool_destroy();
}

// Blok sa refs = 3 vraca se u pool tek posle treceg block_release.
static void test_refcount()
{
    CHECK(pool_init(4));

    MsgBlock* b = pool_acquire();
    CHECK(b != NULL);
    CHECK(b->refs == 1);
    CHECK(pool_free_count() == 3);

    block_addref(b);
    block_addref(b);
    CHECK(b->refs == 3);

    block_release(b);
    CHECK(pool_free_count() == 3);          // jos dva drzaoca
    block_release(b);
    CHECK(pool_free_count() == 3);          // jos jedan drzalac
    block_release(b);
    CHECK(pool_free_count() == 4);          // poslednji vratio blok

    block_release(NULL);                    // ne sme da pukne
    CHECK(pool_free_count() == 4);

    pool_destroy();
}

// Dupla inicijalizacija i los argument se odbijaju.
static void test_init_errors()
{
    CHECK(!pool_init(0));
    CHECK(pool_init(2));
    CHECK(!pool_init(2));                   // vec inicijalizovan
    pool_destroy();
    CHECK(pool_init(2));                    // posle destroy opet moze
    pool_destroy();
}

// Cetiri niti uzimaju i vracaju blokove; niko ne sme da dobije tudj blok.
struct PoolWorker {
    int id;
    int rounds;
    int errors;                             // pise samo ta nit, cita main posle cekanja
};

static DWORD WINAPI pool_thread(LPVOID p)
{
    PoolWorker* w = (PoolWorker*)p;
    for (int i = 0; i < w->rounds; ++i) {
        MsgBlock* a = pool_acquire();
        MsgBlock* b = pool_acquire();
        if (a == NULL || b == NULL) {       // pool je dovoljno velik, ovo ne sme da se desi
            ++w->errors;
            block_release(a);
            block_release(b);
            continue;
        }
        a->data[0] = (char)w->id;
        b->data[0] = (char)w->id;
        if (a == b || a->data[0] != (char)w->id || b->data[0] != (char)w->id)
            ++w->errors;                    // neko drugi je upisao u nas blok
        block_release(b);
        block_release(a);
    }
    return 0;
}

static void test_threads()
{
    const int THREADS = 4;
    CHECK(pool_init(POOL_BLOCKS));

    PoolWorker workers[4];
    HANDLE threads[4];
    for (int i = 0; i < THREADS; ++i) {
        workers[i].id = i + 1;
        workers[i].rounds = 100000;
        workers[i].errors = 0;
        threads[i] = CreateThread(NULL, 0, pool_thread, &workers[i], 0, NULL);
        CHECK(threads[i] != NULL);
    }
    WaitForMultipleObjects(THREADS, threads, TRUE, INFINITE);

    int errors = 0;
    for (int i = 0; i < THREADS; ++i) {
        errors += workers[i].errors;
        CloseHandle(threads[i]);
    }
    CHECK(errors == 0);
    CHECK(pool_free_count() == POOL_BLOCKS);    // nista nije izgubljeno

    pool_destroy();
}
// Spisak neisporucenih poruka: oslobadjanje vraca sve blokove, a nepopunjene stavke ne smetaju.
static void test_dead_snapshot()
{
    CHECK(pool_init(32));

    DeadSnapshot* empty = dead_snapshot_create(0);
    CHECK(empty != NULL && empty->count == 0);
    dead_snapshot_release(empty);

    DeadSnapshot* s = dead_snapshot_create(10);
    CHECK(s != NULL && s->count == 10 && s->items != NULL);
    int allEmpty = 1;
    for (int i = 0; i < 10; ++i)
        if (s->items[i].block != NULL)
            allEmpty = 0;
    CHECK(allEmpty);

    for (int i = 0; i < 7; ++i) {                  // popunjeno je samo 7 od 10 stavki
        s->items[i].messageId = i;
        s->items[i].block = pool_acquire();
    }
    CHECK(pool_free_count() == 32 - 7);

    MsgBlock* shared = s->items[3].block;          // jos neko drzi blok iz spiska
    block_addref(shared);
    dead_snapshot_release(s);
    CHECK(pool_free_count() == 32 - 1);
    CHECK(shared->refs == 1);
    block_release(shared);
    CHECK(pool_free_count() == 32);

    CHECK(dead_snapshot_create(-1) == NULL);
    dead_snapshot_release(NULL);
    pool_destroy();
}

void test_pool()
{
    test_take_all_blocks();
    test_refcount();
    test_init_errors();
    test_threads();
    test_dead_snapshot();
}