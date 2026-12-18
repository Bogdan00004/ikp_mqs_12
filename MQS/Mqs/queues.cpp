// queues.cpp - lokalni redovi
//
// Poruke koje cekaju su u Fifo-u, a poruka u isporuci je u inFlightItem. Mapa seen pamti
// poruke sa potvrdom (ceka, u isporuci, isporucena), da se ponovljeno slanje ne upise opet.
// Isporucene su i u Fifo-u delivered, po vremenu isporuke, pa se stare brisu sa pocetka.
#include "queues.h"
#include "buffer_pool.h"
#include "hash_map.h"
#include "ring_buffer.h"
#include <stdlib.h>

constexpr int QUEUE_INITIAL = 64;

struct SeenKey { int serviceId; int connId; int messageId; };

enum SeenState { SEEN_WAITING, SEEN_IN_DELIVERY, SEEN_DELIVERED };
struct SeenEntry { SeenState state; };

struct DeliveredRec {
    SeenKey   key;
    ULONGLONG time;             // GetTickCount64() u trenutku potvrde
};

struct LocalQueue {
    int              id;
    CRITICAL_SECTION cs;        // stiti sva polja ispod
    Fifo*            items;     // QItem, poruke koje cekaju
    HashMap*         seen;      // SeenKey -> SeenEntry, samo poruke sa potvrdom
    Fifo*            delivered; // DeliveredRec, najstarija isporuka je prva
    int              subscriberConn;    // 0 = nema pretplatnika
    bool             inFlight;
    QItem            inFlightItem;
    DWORD            inFlightThread;    // nit koja je uzela poruku
};

static HashMap* s_queues = NULL;        // int queueId -> LocalQueue; ne menja se posle starta

static SeenKey key_of(const QItem* it)
{
    SeenKey k = { it->senderServiceId, it->senderConnId, it->messageId };
    return k;
}

//  pravljenje i oslobadjanje

static void free_entry(const void*, void* value, void*)
{
    free(value);
}

static void free_queue(const void*, void* value, void*)
{
    LocalQueue* q = (LocalQueue*)value;
    if (q->items != NULL) {
        QItem it = {};
        while (fifo_pop_front(q->items, &it))
            block_release(it.block);
    }
    if (q->inFlight)
        block_release(q->inFlightItem.block);
    hm_foreach(q->seen, free_entry, NULL);
    hm_destroy(q->seen);
    fifo_destroy(q->items);
    fifo_destroy(q->delivered);
    DeleteCriticalSection(&q->cs);
    free(q);
}

static LocalQueue* create_queue(int id)
{
    LocalQueue* q = (LocalQueue*)calloc(1, sizeof(LocalQueue));
    if (q == NULL)
        return NULL;
    InitializeCriticalSection(&q->cs);
    q->id = id;
    q->items = fifo_create((int)sizeof(QItem), QUEUE_INITIAL);
    q->seen = hm_create((int)sizeof(SeenKey), QUEUE_INITIAL);
    q->delivered = fifo_create((int)sizeof(DeliveredRec), QUEUE_INITIAL);
    if (q->items == NULL || q->seen == NULL || q->delivered == NULL) {
        free_queue(NULL, q, NULL);
        return NULL;
    }
    return q;
}

bool queues_init(const int* ids, int n)
{
    if (s_queues != NULL || n < 0 || (ids == NULL && n > 0))
        return false;
    s_queues = hm_create((int)sizeof(int), 64);
    if (s_queues == NULL)
        return false;
    for (int i = 0; i < n; ++i) {
        LocalQueue* q = create_queue(ids[i]);
        if (q == NULL || !hm_put(s_queues, &ids[i], q)) {
            if (q != NULL)
                free_queue(NULL, q, NULL);
            queues_destroy();
            return false;
        }
    }
    return true;
}

void queues_destroy()
{
    if (s_queues == NULL)
        return;
    hm_foreach(s_queues, free_queue, NULL);
    hm_destroy(s_queues);
    s_queues = NULL;
}

LocalQueue* queue_find(int queueId)
{
    return (LocalQueue*)hm_get(s_queues, &queueId);
}

//  vidjene poruke (sve funkcije se zovu pod sekcijom reda)

static void set_seen(LocalQueue* q, const QItem* it, SeenState state)
{
    if (!it->needAck)
        return;
    SeenKey k = key_of(it);
    SeenEntry* e = (SeenEntry*)hm_get(q->seen, &k);
    if (e != NULL)
        e->state = state;
}

static void forget_seen(LocalQueue* q, const SeenKey* k)
{
    free(hm_remove(q->seen, k));
}

// Brise zapise o porukama isporucenim pre vise od 4*T.
static void clean_delivered(LocalQueue* q)
{
    ULONGLONG keep = (ULONGLONG)MAX_SENDS * (ULONGLONG)(g_cfg.T_ms > 0 ? g_cfg.T_ms : 1);
    ULONGLONG now = GetTickCount64();
    DeliveredRec r = {};
    while (fifo_pop_front(q->delivered, &r)) {
        if (now - r.time <= keep) {
            fifo_push_front(q->delivered, &r);      // mesto je upravo oslobodjeno
            break;
        }
        forget_seen(q, &r.key);
    }
}

//  upis

EnqueueResult queue_enqueue(LocalQueue* q, const QItem* item)
{
    if (q == NULL || item == NULL || item->block == NULL)
        return ENQ_NO_MEMORY;

    EnqueueResult result = ENQ_ADDED;
    SeenKey k = key_of(item);
    EnterCriticalSection(&q->cs);
    clean_delivered(q);
    if (item->needAck) {
        SeenEntry* e = (SeenEntry*)hm_get(q->seen, &k);
        if (e != NULL) {
            result = e->state == SEEN_DELIVERED ? ENQ_DUPLICATE_DELIVERED : ENQ_DUPLICATE_WAITING;
        } else {
            e = (SeenEntry*)malloc(sizeof(SeenEntry));
            if (e != NULL)
                e->state = SEEN_WAITING;
            if (!hm_put(q->seen, &k, e)) {          // odbija i e == NULL
                free(e);
                result = ENQ_NO_MEMORY;
            }
        }
    }
    if (result == ENQ_ADDED) {
        if (fifo_push_back(q->items, item)) {
            block_addref(item->block);
        } else {
            if (item->needAck)
                forget_seen(q, &k);
            result = ENQ_NO_MEMORY;
        }
    }
    LeaveCriticalSection(&q->cs);
    return result;
}

//  pretplata i isporuka

// Prekida isporuku u toku i vraca poruku na pocetak reda. Poziva se pod sekcijom.
// Ako nema memorije, poruka se odbacuje i zaboravlja, pa ponovno slanje moze da je upise;
// tada vraca blok koji pozivalac oslobadja van sekcije, inace NULL.
static MsgBlock* return_in_flight(LocalQueue* q)
{
    q->inFlight = false;
    if (fifo_push_front(q->items, &q->inFlightItem)) {
        set_seen(q, &q->inFlightItem, SEEN_WAITING);
        return NULL;
    }
    if (q->inFlightItem.needAck) {
        SeenKey k = key_of(&q->inFlightItem);
        forget_seen(q, &k);
    }
    return q->inFlightItem.block;
}

bool queue_subscribe(LocalQueue* q, int connId)
{
    if (q == NULL || connId == 0)
        return false;
    EnterCriticalSection(&q->cs);
    bool ok = q->subscriberConn == 0;
    if (ok)
        q->subscriberConn = connId;
    LeaveCriticalSection(&q->cs);
    return ok;
}

static void unsubscribe_one(const void*, void* value, void* ctx)
{
    LocalQueue* q = (LocalQueue*)value;
    int connId = *(const int*)ctx;
    MsgBlock* dropped = NULL;

    EnterCriticalSection(&q->cs);
    if (q->subscriberConn == connId) {
        q->subscriberConn = 0;
        if (q->inFlight)
            dropped = return_in_flight(q);
    }
    LeaveCriticalSection(&q->cs);

    if (dropped != NULL)
        block_release(dropped);
}

void queue_unsubscribe(int connId)
{
    if (connId != 0)
        hm_foreach(s_queues, unsubscribe_one, &connId);
}

bool queue_take_for_delivery(int queueId, int* subscriberConnId, int* messageId, MsgBlock** block)
{
    LocalQueue* q = queue_find(queueId);
    if (q == NULL)
        return false;

    EnterCriticalSection(&q->cs);
    bool ok = q->subscriberConn != 0 && !q->inFlight && fifo_pop_front(q->items, &q->inFlightItem);
    if (ok) {
        q->inFlight = true;
        q->inFlightThread = GetCurrentThreadId();
        set_seen(q, &q->inFlightItem, SEEN_IN_DELIVERY);
        *subscriberConnId = q->subscriberConn;
        *messageId = q->inFlightItem.messageId;
        *block = q->inFlightItem.block;
        block_addref(*block);                   // red zadrzava svoju referencu do potvrde
    }
    LeaveCriticalSection(&q->cs);
    return ok;
}

// Dok radnik ceka na slanje starom pretplatniku, red moze da dobije novog, a drugi radnik
// da mu isporucuje istu poruku. Provera niti cuva tu novu isporuku od zakasnelog javljanja
// prvog radnika.
void queue_delivery_failed(int queueId, int messageId)
{
    LocalQueue* q = queue_find(queueId);
    if (q == NULL)
        return;

    MsgBlock* dropped = NULL;
    EnterCriticalSection(&q->cs);
    if (q->inFlight && q->inFlightItem.messageId == messageId && q->inFlightThread == GetCurrentThreadId())
        dropped = return_in_flight(q);
    LeaveCriticalSection(&q->cs);

    if (dropped != NULL)
        block_release(dropped);
}

bool queue_confirm(LocalQueue* q, int connId, int messageId, QItem* item)
{
    if (q == NULL || item == NULL)
        return false;

    EnterCriticalSection(&q->cs);
    bool ok = q->inFlight && q->subscriberConn == connId && q->inFlightItem.messageId == messageId;
    if (ok) {
        q->inFlight = false;
        *item = q->inFlightItem;                // referenca reda prelazi na pozivaoca
        if (item->needAck) {
            DeliveredRec r = { key_of(item), GetTickCount64() };
            if (fifo_push_back(q->delivered, &r))
                set_seen(q, item, SEEN_DELIVERED);
            else
                forget_seen(q, &r.key);         // bez evidencije zapis nikad ne bi bio obrisan
        }
    }
    LeaveCriticalSection(&q->cs);
    return ok;
}

bool queue_has_waiting(LocalQueue* q)
{
    if (q == NULL)
        return false;
    EnterCriticalSection(&q->cs);
    bool any = fifo_count(q->items) > 0;
    LeaveCriticalSection(&q->cs);
    return any;
}
