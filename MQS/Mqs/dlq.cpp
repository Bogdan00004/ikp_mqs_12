// dlq.cpp - red neisporucenih poruka
//
// Spoljna HashMapa: queueId -> DlqQueue. U DlqQueue: HashMapa (connId, messageId) -> DlqItem
// za pristup u O(1) i dvostruka lista iz koraka 2.2 za redosled dodavanja (polje deadline
// se ovde ne koristi). Stavke se ne zauzimaju po cvoru liste: DNode je u samoj stavci.
#include "dlq.h"
#include "buffer_pool.h"
#include "deadline_list.h"
#include "hash_map.h"
#include <stddef.h>
#include <stdlib.h>

struct DlqKey { int connId; int messageId; };

struct DlqItem {
    DlqKey    key;
    MsgBlock* block;        // referenca koju drzi DLQ
    DNode     node;         // mesto u redosledu dodavanja
};

struct DlqQueue {
    int      queueId;
    HashMap* items;         // DlqKey -> DlqItem
    DList    order;
};

static CRITICAL_SECTION  s_cs;
static HashMap*          s_queues = NULL;          // int queueId -> DlqQueue
static DlqClientExistsFn s_clientExists = NULL;
static int               s_count = 0;

static DlqItem* item_of(DNode* n)
{
    return (DlqItem*)((char*)n - offsetof(DlqItem, node));
}

bool dlq_init(DlqClientExistsFn clientExists)
{
    s_queues = hm_create((int)sizeof(int), 64);
    if (s_queues == NULL)
        return false;
    s_clientExists = clientExists;
    s_count = 0;
    InitializeCriticalSection(&s_cs);
    return true;
}

static void free_queue(const void*, void* value, void*)
{
    DlqQueue* q = (DlqQueue*)value;
    for (DNode* n = dl_first(&q->order); n != NULL; ) {
        DNode* next = n->next;
        DlqItem* it = item_of(n);
        block_release(it->block);
        free(it);
        n = next;
    }
    hm_destroy(q->items);
    free(q);
}

void dlq_destroy()
{
    if (s_queues == NULL)
        return;
    hm_foreach(s_queues, free_queue, NULL);
    hm_destroy(s_queues);
    s_queues = NULL;
    s_count = 0;
    DeleteCriticalSection(&s_cs);
}

// Poziva se pod sekcijom. create = true pravi red ako ga nema.
static DlqQueue* find_queue(int queueId, bool create)
{
    DlqQueue* q = (DlqQueue*)hm_get(s_queues, &queueId);
    if (q != NULL || !create)
        return q;

    q = (DlqQueue*)malloc(sizeof(DlqQueue));
    if (q == NULL)
        return NULL;
    q->queueId = queueId;
    q->items = hm_create((int)sizeof(DlqKey), 64);
    dl_init(&q->order);
    if (q->items == NULL || !hm_put(s_queues, &queueId, q)) {
        hm_destroy(q->items);
        free(q);
        return NULL;
    }
    return q;
}

// Skida stavku iz mape i liste reda; vraca je pozivaocu. Poziva se pod sekcijom.
static DlqItem* unlink_item(DlqQueue* q, const DlqKey* key)
{
    DlqItem* it = (DlqItem*)hm_remove(q->items, key);
    if (it != NULL) {
        dl_remove(&q->order, &it->node);
        --s_count;
    }
    return it;
}

bool dlq_add(int queueId, int connId, int messageId, MsgBlock* block)
{
    if (block == NULL)
        return false;
    // Prozor izmedju provere i upisa je prihvatljiv: sve se oslobodi pri gasenju.
    if (s_clientExists != NULL && !s_clientExists(connId))
        return false;

    DlqItem* it = (DlqItem*)malloc(sizeof(DlqItem));
    if (it == NULL)
        return false;
    it->key.connId = connId;
    it->key.messageId = messageId;
    it->block = block;
    dl_node_init(&it->node);

    EnterCriticalSection(&s_cs);
    DlqQueue* q = find_queue(queueId, true);
    bool ok = q != NULL && hm_put(q->items, &it->key, it);
    if (ok) {
        dl_push_back(&q->order, &it->node);
        block_addref(block);
        ++s_count;
    }
    LeaveCriticalSection(&s_cs);

    if (!ok)
        free(it);
    return ok;
}

DeadSnapshot* dlq_snapshot(int queueId, int connId)
{
    EnterCriticalSection(&s_cs);
    DlqQueue* q = find_queue(queueId, false);
    int n = 0;
    if (q != NULL)
        for (DNode* p = dl_first(&q->order); p != NULL; p = p->next)
            if (item_of(p)->key.connId == connId)
                ++n;

    DeadSnapshot* s = dead_snapshot_create(n);
    if (s != NULL && n > 0) {
        int i = 0;
        for (DNode* p = dl_first(&q->order); p != NULL; p = p->next) {
            DlqItem* it = item_of(p);
            if (it->key.connId != connId)
                continue;
            s->items[i].messageId = it->key.messageId;
            s->items[i].block = it->block;
            block_addref(it->block);
            ++i;
        }
    }
    LeaveCriticalSection(&s_cs);
    return s;
}

bool dlq_take(int queueId, int connId, int messageId, MsgBlock** block)
{
    DlqKey key = { connId, messageId };
    EnterCriticalSection(&s_cs);
    DlqQueue* q = find_queue(queueId, false);
    DlqItem* it = q != NULL ? unlink_item(q, &key) : NULL;
    LeaveCriticalSection(&s_cs);

    if (it == NULL)
        return false;
    if (block != NULL)
        *block = it->block;                 // referenca DLQ-a prelazi na pozivaoca
    else
        block_release(it->block);
    free(it);
    return true;
}

bool dlq_remove(int queueId, int connId, int messageId)
{
    return dlq_take(queueId, connId, messageId, NULL);
}

bool dlq_has(int queueId, int connId, int messageId)
{
    DlqKey key = { connId, messageId };
    EnterCriticalSection(&s_cs);
    DlqQueue* q = find_queue(queueId, false);
    bool ok = q != NULL && hm_get(q->items, &key) != NULL;
    LeaveCriticalSection(&s_cs);
    return ok;
}

struct PurgeCtx {
    int       connId;
    DlqItem*  removed;      // jednostruko povezan spisak kroz node.next, za oslobadjanje van sekcije
    int       count;
};

// Menja samo unutrasnju mapu i listu reda, ne spoljnu mapu, pa je dozvoljeno u hm_foreach.
static void purge_queue(const void*, void* value, void* ctx)
{
    DlqQueue* q = (DlqQueue*)value;
    PurgeCtx* c = (PurgeCtx*)ctx;
    for (DNode* p = dl_first(&q->order); p != NULL; ) {
        DNode* next = p->next;
        DlqItem* it = item_of(p);
        if (it->key.connId == c->connId) {
            unlink_item(q, &it->key);
            it->node.next = c->removed != NULL ? &c->removed->node : NULL;
            c->removed = it;
            ++c->count;
        }
        p = next;
    }
}

int dlq_purge_client(int connId)
{
    PurgeCtx c = { connId, NULL, 0 };
    EnterCriticalSection(&s_cs);
    hm_foreach(s_queues, purge_queue, &c);
    LeaveCriticalSection(&s_cs);

    for (DlqItem* it = c.removed; it != NULL; ) {
        DlqItem* next = it->node.next != NULL ? item_of(it->node.next) : NULL;
        block_release(it->block);
        free(it);
        it = next;
    }
    return c.count;
}

int dlq_count()
{
    EnterCriticalSection(&s_cs);
    int n = s_count;
    LeaveCriticalSection(&s_cs);
    return n;
}
