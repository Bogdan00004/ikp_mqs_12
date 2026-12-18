// test_queues.cpp - testovi za lokalne redove i spisak udaljenih redova
#include "common.h"
#include "buffer_pool.h"
#include "queues.h"
#include "remote_queues.h"
#include "test_util.h"

constexpr int POOL_SIZE = 64;
constexpr int MANY = 10000;
constexpr int SHORT_T_MS = 20;
constexpr int LONG_T_MS = 60000;        // zapisi o isporucenim ne zastarevaju tokom testa
constexpr int SUB = 50;                 // veza pretplatnika
constexpr int SUB2 = 51;

static const int s_ids[3] = { 1, 2, 3 };

static QItem make_item(int connId, int messageId, bool needAck, MsgBlock* b)
{
    QItem it = { 1, connId, messageId, needAck, b };
    return it;
}

static EnqueueResult put(int queueId, int connId, int messageId, bool needAck, MsgBlock* b)
{
    QItem it = make_item(connId, messageId, needAck, b);
    return queue_enqueue(queue_find(queueId), &it);
}

// Uzima poruku i odmah vraca radnikovu referencu. Vraca messageId, a -1 kad nema sta da se uzme.
static int take(int queueId, int* connId)
{
    int conn = 0, id = -1;
    MsgBlock* b = NULL;
    if (!queue_take_for_delivery(queueId, &conn, &id, &b))
        return -1;
    block_release(b);
    if (connId != NULL)
        *connId = conn;
    return id;
}

static bool confirm(int queueId, int connId, int messageId)
{
    QItem it = {};
    if (!queue_confirm(queue_find(queueId), connId, messageId, &it))
        return false;
    block_release(it.block);
    return true;
}

// Svaki test pocinje od praznih redova.
static void reset()
{
    queues_destroy();
    CHECK(queues_init(s_ids, 3));
}

//  pravljenje tabele

static void test_init()
{
    const int twice[3] = { 4, 5, 4 };
    CHECK(!queues_init(twice, 3));              // ponovljen ID
    CHECK(queue_find(4) == NULL);
    CHECK(!queues_init(NULL, 2));

    CHECK(queues_init(s_ids, 3));
    CHECK(!queues_init(s_ids, 3));              // vec postoji
    CHECK(queue_find(1) != NULL && queue_find(2) != NULL && queue_find(3) != NULL);
    CHECK(queue_find(1) != queue_find(2));
    CHECK(queue_find(4) == NULL);
    CHECK(take(4, NULL) == -1);                 // nepoznat red
    queue_delivery_failed(4, 1);
}

//  redosled, pretplata i isporuka u toku

static void test_fifo_and_subscribe(MsgBlock* b)
{
    reset();
    LocalQueue* q = queue_find(1);
    CHECK(!queue_has_waiting(q));
    for (int i = 0; i < 200; ++i)               // vise od pocetnog kapaciteta
        CHECK(put(1, 10, i, i % 2 == 0, b) == ENQ_ADDED);
    CHECK(b->refs == 201);
    CHECK(queue_has_waiting(q));
    CHECK(!queue_has_waiting(queue_find(2)));

    CHECK(take(1, NULL) == -1);                 // nema pretplatnika
    CHECK(!queue_subscribe(q, 0));
    CHECK(queue_subscribe(q, SUB));
    CHECK(!queue_subscribe(q, SUB2));           // red vec ima pretplatnika
    CHECK(queue_subscribe(queue_find(2), SUB)); // isti proces na drugom redu

    bool order = true, single = true, confirmed = true;
    for (int i = 0; i < 200; ++i) {
        int conn = 0;
        order = take(1, &conn) == i && conn == SUB && order;
        single = take(1, NULL) == -1 && single; // isporuka je u toku
        confirmed = confirm(1, SUB, i) && confirmed;
    }
    CHECK(order);
    CHECK(single);
    CHECK(confirmed);
    CHECK(take(1, NULL) == -1);                 // prazan red
    CHECK(!queue_has_waiting(q));
    CHECK(b->refs == 1);
}

static void test_confirm(MsgBlock* b)
{
    reset();
    LocalQueue* q = queue_find(1);
    CHECK(queue_subscribe(q, SUB));
    CHECK(put(1, 10, 7, true, b) == ENQ_ADDED);
    CHECK(put(1, 10, 8, true, b) == ENQ_ADDED);
    CHECK(!confirm(1, SUB, 7));                 // isporuka nije pocela

    int conn = 0, id = 0;
    MsgBlock* got = NULL;
    CHECK(queue_take_for_delivery(1, &conn, &id, &got));
    CHECK(got == b && id == 7 && conn == SUB);
    CHECK(b->refs == 4);                        // test + dve poruke u redu + radnik
    if (got != NULL)
        block_release(got);

    CHECK(!confirm(1, SUB, 8));                 // pogresan messageId
    CHECK(!confirm(1, SUB2, 7));                // nije pretplatnik
    CHECK(take(1, NULL) == -1);                 // isporuka je i dalje u toku

    QItem it = {};
    CHECK(queue_confirm(q, SUB, 7, &it));
    CHECK(it.senderServiceId == 1 && it.senderConnId == 10 && it.messageId == 7 && it.needAck && it.block == b);
    CHECK(b->refs == 3);                        // referenca reda je presla na pozivaoca
    if (it.block != NULL)
        block_release(it.block);
    CHECK(!confirm(1, SUB, 7));                 // druga potvrda iste poruke
    CHECK(take(1, NULL) == 8);
    CHECK(confirm(1, SUB, 8));
    CHECK(b->refs == 1);
}

static DWORD WINAPI fail_other_thread(LPVOID)
{
    queue_delivery_failed(1, 1);
    return 0;
}

static void test_failed_and_unsubscribe(MsgBlock* b)
{
    reset();
    LocalQueue* q = queue_find(1);
    CHECK(queue_subscribe(q, SUB));
    for (int i = 1; i <= 3; ++i)
        CHECK(put(1, 10, i, true, b) == ENQ_ADDED);

    CHECK(take(1, NULL) == 1);
    queue_delivery_failed(1, 2);                // nije poruka u isporuci
    CHECK(take(1, NULL) == -1);
    queue_delivery_failed(1, 1);
    CHECK(take(1, NULL) == 1);                  // ista poruka ponovo

    queue_unsubscribe(SUB2);                    // nije pretplatnik: bez promene
    CHECK(take(1, NULL) == -1);
    queue_unsubscribe(SUB);
    CHECK(!confirm(1, SUB, 1));                 // potvrda posle odjave
    CHECK(take(1, NULL) == -1);                 // nema pretplatnika
    CHECK(put(1, 10, 1, true, b) == ENQ_DUPLICATE_WAITING);

    // Novi pretplatnik dobija sve poruke redom, pocev od vracene.
    CHECK(queue_subscribe(q, SUB2));
    int conn = 0;
    CHECK(take(1, &conn) == 1 && conn == SUB2);

    // Zakasnelo javljanje radnika koji je poruku slao starom pretplatniku.
    HANDLE h = CreateThread(NULL, 0, fail_other_thread, NULL, 0, NULL);
    CHECK(h != NULL);
    if (h != NULL) {
        CHECK(WaitForSingleObject(h, 10000) == WAIT_OBJECT_0);
        CloseHandle(h);
    }
    CHECK(take(1, NULL) == -1);                 // nova isporuka je i dalje u toku
    CHECK(confirm(1, SUB2, 1));
    CHECK(take(1, NULL) == 2);
    CHECK(confirm(1, SUB2, 2));
    CHECK(take(1, NULL) == 3);
    CHECK(confirm(1, SUB2, 3));
    CHECK(b->refs == 1);

    // Odjava skida pretplatu u svim redovima tog procesa, a tudju ne dira.
    CHECK(queue_subscribe(queue_find(2), SUB2));
    CHECK(queue_subscribe(queue_find(3), SUB));
    queue_unsubscribe(SUB2);
    CHECK(queue_subscribe(q, SUB));
    CHECK(queue_subscribe(queue_find(2), SUB));
    CHECK(!queue_subscribe(queue_find(3), SUB2));
}

//  duplikati

static void test_duplicates(MsgBlock* b)
{
    reset();
    CHECK(queue_subscribe(queue_find(1), SUB));
    CHECK(put(1, 10, 5, true, b) == ENQ_ADDED);
    CHECK(put(1, 10, 5, true, b) == ENQ_DUPLICATE_WAITING);
    CHECK(b->refs == 2);                        // duplikat ne uzima referencu
    CHECK(put(1, 11, 5, true, b) == ENQ_ADDED); // isti messageId drugog procesa
    QItem other = make_item(10, 5, true, b);
    other.senderServiceId = 2;                  // ista veza i messageId, drugi servis
    CHECK(queue_enqueue(queue_find(1), &other) == ENQ_ADDED);
    CHECK(put(2, 10, 5, true, b) == ENQ_ADDED); // drugi red

    CHECK(take(1, NULL) == 5);
    CHECK(put(1, 10, 5, true, b) == ENQ_DUPLICATE_WAITING);     // u isporuci
    CHECK(confirm(1, SUB, 5));
    CHECK(put(1, 10, 5, true, b) == ENQ_DUPLICATE_DELIVERED);
    CHECK(put(1, 11, 5, true, b) == ENQ_DUPLICATE_WAITING);     // ona jos ceka

    // Poruke bez potvrde nemaju duplikata.
    CHECK(put(3, 10, 9, false, b) == ENQ_ADDED);
    CHECK(put(3, 10, 9, false, b) == ENQ_ADDED);
    CHECK(put(3, 10, 9, true, b) == ENQ_ADDED);

    QItem empty = make_item(10, 6, true, NULL);
    CHECK(queue_enqueue(queue_find(1), &empty) == ENQ_NO_MEMORY);
    CHECK(queue_enqueue(NULL, &other) == ENQ_NO_MEMORY);

    reset();                                    // oslobadja i poruke koje cekaju
    CHECK(b->refs == 1);
}

static void test_delivered_cleanup(MsgBlock* b)
{
    reset();
    g_cfg.T_ms = SHORT_T_MS;
    CHECK(queue_subscribe(queue_find(1), SUB));
    CHECK(put(1, 10, 1, true, b) == ENQ_ADDED);
    CHECK(put(1, 10, 2, true, b) == ENQ_ADDED);
    CHECK(take(1, NULL) == 1);
    CHECK(confirm(1, SUB, 1));
    Sleep(MAX_SENDS * SHORT_T_MS + 40);         // sat ima korak od oko 16 ms

    CHECK(put(1, 10, 1, true, b) == ENQ_ADDED);                 // zapis je obrisan
    CHECK(put(1, 10, 2, true, b) == ENQ_DUPLICATE_WAITING);     // poruka koja ceka ne zastareva
    g_cfg.T_ms = LONG_T_MS;
    CHECK(take(1, NULL) == 2);
    CHECK(confirm(1, SUB, 2));
    CHECK(take(1, NULL) == 1);
    CHECK(confirm(1, SUB, 1));
    CHECK(put(1, 10, 1, true, b) == ENQ_DUPLICATE_DELIVERED);   // nova isporuka se opet pamti
    CHECK(put(1, 10, 2, true, b) == ENQ_DUPLICATE_DELIVERED);
    CHECK(b->refs == 1);
}

//  jedna nit upisuje, vise niti isporucuje

struct DeliverArgs {
    volatile LONG next;         // sledeci ocekivani messageId
    volatile LONG active;       // broj isporuka u toku
    volatile LONG errors;
    volatile LONG failures;     // namerno neuspele isporuke
    ULONGLONG     limit;
};

static DWORD WINAPI deliver_worker(LPVOID p)
{
    DeliverArgs* a = (DeliverArgs*)p;
    int round = 0;
    while (a->next < MANY && GetTickCount64() < a->limit) {
        int conn = 0, id = 0;
        MsgBlock* b = NULL;
        if (!queue_take_for_delivery(1, &conn, &id, &b)) {
            SwitchToThread();
            continue;
        }
        if (InterlockedIncrement(&a->active) != 1 || conn != SUB || id != a->next)
            InterlockedIncrement(&a->errors);
        block_release(b);
        bool fail = ++round % 5 == 0;
        if (!fail)
            InterlockedIncrement(&a->next);
        InterlockedDecrement(&a->active);       // pre vracanja: posle toga druga nit sme da uzme
        if (fail) {
            InterlockedIncrement(&a->failures);
            queue_delivery_failed(1, id);
        } else if (!confirm(1, SUB, id)) {
            InterlockedIncrement(&a->errors);
        }
    }
    return 0;
}

static void test_concurrent_delivery(MsgBlock* b)
{
    reset();
    CHECK(queue_subscribe(queue_find(1), SUB));
    DeliverArgs a = { 0, 0, 0, 0, GetTickCount64() + 30000 };
    HANDLE h[WORKER_COUNT] = {};
    for (int i = 0; i < WORKER_COUNT; ++i) {
        h[i] = CreateThread(NULL, 0, deliver_worker, &a, 0, NULL);
        CHECK(h[i] != NULL);
    }
    int added = 0;
    for (int i = 0; i < MANY; ++i)
        if (put(1, 10, i, true, b) == ENQ_ADDED)
            ++added;
    for (int i = 0; i < WORKER_COUNT; ++i)
        if (h[i] != NULL) {
            CHECK(WaitForSingleObject(h[i], 40000) == WAIT_OBJECT_0);
            CloseHandle(h[i]);
        }
    CHECK(added == MANY);
    CHECK(a.next == MANY);                      // sve su isporucene, redom i po jedna
    CHECK(a.errors == 0);
    CHECK(a.failures > 0);
    CHECK(!queue_has_waiting(queue_find(1)));
    CHECK(b->refs == 1);
}

//  udaljeni redovi

struct RemoteArgs {
    volatile LONG stop;
    volatile LONG errors;
    volatile LONG reads;
};

static DWORD WINAPI remote_reader(LPVOID p)
{
    RemoteArgs* a = (RemoteArgs*)p;
    while (!a->stop) {
        if (!remote_has(100) || remote_has(999))    // 100 je u svakom spisku, 999 ni u jednom
            InterlockedIncrement(&a->errors);
        InterlockedIncrement(&a->reads);
    }
    return 0;
}

static void test_remote()
{
    reset();
    CHECK(remote_init());
    CHECK(!remote_init());
    CHECK(!remote_has(10));
    const int first[4] = { 10, 11, 12, 11 };    // ponovljen ID ne smeta
    CHECK(remote_set(first, 4));
    CHECK(remote_has(10) && remote_has(11) && remote_has(12));
    CHECK(!remote_has(1));
    CHECK(!remote_conflicts_with_local(first, 4));
    const int mixed[2] = { 20, 3 };
    CHECK(remote_conflicts_with_local(mixed, 2));
    CHECK(!remote_conflicts_with_local(NULL, 0));

    const int second[1] = { 12 };
    CHECK(remote_set(second, 1));               // zamenjuje ceo spisak
    CHECK(!remote_has(10) && remote_has(12));
    CHECK(!remote_set(NULL, 1));
    CHECK(remote_has(12));                      // neuspeh ne dira stari spisak
    CHECK(remote_set(NULL, 0));
    CHECK(!remote_has(12));

    const int listA[2] = { 100, 101 };
    const int listB[2] = { 102, 100 };
    CHECK(remote_set(listA, 2));
    RemoteArgs a = { 0, 0, 0 };
    HANDLE h[4] = {};
    for (int i = 0; i < 4; ++i) {
        h[i] = CreateThread(NULL, 0, remote_reader, &a, 0, NULL);
        CHECK(h[i] != NULL);
    }
    bool ok = true;
    ULONGLONG limit = GetTickCount64() + 10000;
    for (int i = 0; i < 5000 || (a.reads == 0 && GetTickCount64() < limit); ++i)
        ok = remote_set(i % 2 == 0 ? listB : listA, 2) && ok;
    InterlockedExchange(&a.stop, 1);
    for (int i = 0; i < 4; ++i)
        if (h[i] != NULL) {
            CHECK(WaitForSingleObject(h[i], 10000) == WAIT_OBJECT_0);
            CloseHandle(h[i]);
        }
    CHECK(ok);
    CHECK(a.reads > 0);
    CHECK(a.errors == 0);
    remote_destroy();
    remote_destroy();                           // drugi put bez posledica
    CHECK(!remote_has(100));
}

//  destroy sa porukama koje cekaju i porukom u isporuci

static void test_destroy_with_items(MsgBlock* b)
{
    reset();
    CHECK(queue_subscribe(queue_find(1), SUB));
    CHECK(put(1, 10, 1, true, b) == ENQ_ADDED);
    CHECK(put(1, 10, 2, false, b) == ENQ_ADDED);
    CHECK(put(2, 10, 3, true, b) == ENQ_ADDED);
    CHECK(take(1, NULL) == 1);
    CHECK(b->refs == 4);
    queues_destroy();
    CHECK(b->refs == 1);
    CHECK(queue_find(1) == NULL);
    queues_destroy();                           // drugi put bez posledica
}

void test_local_queues()
{
    if (!pool_init(POOL_SIZE)) {
        CHECK(false);
        return;
    }
    int oldT = g_cfg.T_ms;
    g_cfg.T_ms = LONG_T_MS;
    MsgBlock* b = pool_acquire();
    CHECK(b != NULL);
    if (b != NULL) {
        test_init();
        test_fifo_and_subscribe(b);
        test_confirm(b);
        test_failed_and_unsubscribe(b);
        test_duplicates(b);
        test_delivered_cleanup(b);
        test_concurrent_delivery(b);
        test_remote();
        test_destroy_with_items(b);
        block_release(b);
    }
    g_cfg.T_ms = oldT;
    CHECK(pool_free_count() == POOL_SIZE);
    pool_destroy();
}
