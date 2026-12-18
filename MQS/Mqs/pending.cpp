// pending.cpp - poruke koje cekaju potvrdu
//
// HashMapa po kljucu (connId, queueId, messageId) daje poruku u O(1), a lista rokova
// (DNode je u samoj poruci) daje najraniji rok u O(1). Vreme se cita unutar kriticne
// sekcije, pa rokovi na listi ne opadaju.
#include "pending.h"
#include "buffer_pool.h"
#include "deadline_list.h"
#include "hash_map.h"
#include <stddef.h>
#include <stdlib.h>

struct PendingMsg {
    PendingKey key;
    bool       local;       // poruka za lokalni red: nema ponovnog slanja, samo novi rok
    int        sendCount;   // koliko slanja je zapoceto (1 do MAX_SENDS)
    MsgBlock*  block;       // referenca koju drzi Pending
    DNode      node;        // cvor u listi rokova; nepovezan dok poruka ceka slanje
};

static CRITICAL_SECTION s_cs;
static HashMap*         s_map = NULL;
static DList            s_list;
static HANDLE           s_evTimer = NULL;

static ULONGLONG t_ms()
{
    return g_cfg.T_ms > 0 ? (ULONGLONG)g_cfg.T_ms : 1;     // rok mora biti posle "sada"
}

// Cvor je prvi clan iza kljuca; adresa poruke se racuna iz adrese cvora.
static PendingMsg* msg_of(DNode* n)
{
    return (PendingMsg*)((char*)n - offsetof(PendingMsg, node));
}

bool pending_init()
{
    s_map = hm_create((int)sizeof(PendingKey), 1024);
    if (s_map == NULL)
        return false;
    s_evTimer = CreateEventW(NULL, FALSE, FALSE, NULL);
    if (s_evTimer == NULL) {
        hm_destroy(s_map);
        s_map = NULL;
        return false;
    }
    InitializeCriticalSection(&s_cs);
    dl_init(&s_list);
    return true;
}

static void free_msg(const void*, void* value, void*)
{
    PendingMsg* m = (PendingMsg*)value;
    block_release(m->block);
    free(m);
}

void pending_destroy()
{
    if (s_map == NULL)
        return;
    hm_foreach(s_map, free_msg, NULL);      // menja samo vrednosti, ne mapu
    hm_destroy(s_map);
    s_map = NULL;
    dl_init(&s_list);
    CloseHandle(s_evTimer);
    s_evTimer = NULL;
    DeleteCriticalSection(&s_cs);
}

bool pending_add(const PendingKey* key, MsgBlock* block, bool local)
{
    if (key == NULL || block == NULL)
        return false;
    PendingMsg* m = (PendingMsg*)malloc(sizeof(PendingMsg));
    if (m == NULL)
        return false;
    m->key = *key;
    m->local = local;
    m->sendCount = 1;
    m->block = block;
    dl_node_init(&m->node);

    EnterCriticalSection(&s_cs);
    bool ok = hm_put(s_map, key, m);
    if (ok)
        block_addref(block);
    LeaveCriticalSection(&s_cs);

    if (!ok)
        free(m);
    return ok;
}

bool pending_arm(const PendingKey* key, int sendNo)
{
    bool wake = false;
    EnterCriticalSection(&s_cs);
    PendingMsg* m = (PendingMsg*)hm_get(s_map, key);
    bool ok = m != NULL && m->sendCount == sendNo;
    if (ok) {
        dl_remove(&s_list, &m->node);       // za slucaj da je rok vec bio postavljen
        m->node.deadline = GetTickCount64() + t_ms();
        dl_push_back(&s_list, &m->node);
        wake = dl_first(&s_list) == &m->node;
    }
    LeaveCriticalSection(&s_cs);

    if (wake)
        SetEvent(s_evTimer);
    return ok;
}

bool pending_exists(const PendingKey* key, int sendNo)
{
    EnterCriticalSection(&s_cs);
    PendingMsg* m = (PendingMsg*)hm_get(s_map, key);
    bool ok = m != NULL && m->sendCount == sendNo;
    LeaveCriticalSection(&s_cs);
    return ok;
}

bool pending_has(const PendingKey* key)
{
    EnterCriticalSection(&s_cs);
    bool ok = hm_get(s_map, key) != NULL;
    LeaveCriticalSection(&s_cs);
    return ok;
}

bool pending_remove(const PendingKey* key)
{
    EnterCriticalSection(&s_cs);
    PendingMsg* m = (PendingMsg*)hm_remove(s_map, key);
    if (m != NULL)
        dl_remove(&s_list, &m->node);
    LeaveCriticalSection(&s_cs);

    if (m == NULL)
        return false;
    block_release(m->block);                // van sekcije: moze da zakljuca pool
    free(m);
    return true;
}

int pending_expire(PendingAction* out, int max)
{
    if (out == NULL || max <= 0)
        return 0;

    int n = 0;
    EnterCriticalSection(&s_cs);
    ULONGLONG now = GetTickCount64();
    DNode* first;
    while (n < max && (first = dl_first(&s_list)) != NULL && first->deadline <= now) {
        PendingMsg* m = msg_of(first);
        dl_remove(&s_list, first);

        if (m->sendCount < MAX_SENDS && m->local) {
            ++m->sendCount;                     // lokalni red: samo novi rok
            first->deadline = now + t_ms();
            dl_push_back(&s_list, first);
            continue;
        }

        PendingAction* a = &out[n++];
        a->key = m->key;
        if (m->sendCount < MAX_SENDS) {
            ++m->sendCount;                     // udaljeni red: rok tek posle slanja
            a->kind = PA_RESEND;
            a->sendNo = m->sendCount;
            a->block = m->block;
            block_addref(m->block);
        } else {
            hm_remove(s_map, &m->key);          // poslednje slanje isteklo: u DLQ
            a->kind = PA_TO_DLQ;
            a->sendNo = m->sendCount;
            a->block = m->block;                // referenca Pending-a prelazi na pozivaoca
            free(m);
        }
    }
    LeaveCriticalSection(&s_cs);
    return n;
}

ULONGLONG pending_next_deadline()
{
    EnterCriticalSection(&s_cs);
    DNode* first = dl_first(&s_list);
    ULONGLONG d = first != NULL ? first->deadline : 0;
    LeaveCriticalSection(&s_cs);
    return d;
}

struct CollectCtx {
    int         connId;
    PendingKey* keys;
    int         count;
};

static void collect_client(const void* key, void* value, void* ctx)
{
    CollectCtx* c = (CollectCtx*)ctx;
    PendingMsg* m = (PendingMsg*)value;
    if (m->key.connId == c->connId)
        c->keys[c->count++] = *(const PendingKey*)key;
}

// Kljucevi se prvo skupe (hm_foreach ne sme da menja mapu), pa se tek onda brisu.
int pending_remove_client(int connId)
{
    MsgBlock** blocks = NULL;
    int removed = 0;

    EnterCriticalSection(&s_cs);
    int total = hm_count(s_map);
    if (total > 0) {
        CollectCtx c = { connId, (PendingKey*)malloc(sizeof(PendingKey) * (size_t)total), 0 };
        blocks = (MsgBlock**)malloc(sizeof(MsgBlock*) * (size_t)total);
        if (c.keys != NULL && blocks != NULL) {
            hm_foreach(s_map, collect_client, &c);
            for (int i = 0; i < c.count; ++i) {
                PendingMsg* m = (PendingMsg*)hm_remove(s_map, &c.keys[i]);
                if (m == NULL)
                    continue;
                dl_remove(&s_list, &m->node);
                blocks[removed++] = m->block;
                free(m);
            }
        }
        free(c.keys);
    }
    LeaveCriticalSection(&s_cs);

    for (int i = 0; i < removed; ++i)
        block_release(blocks[i]);
    free(blocks);
    return removed;
}

HANDLE pending_timer_event()
{
    return s_evTimer;
}

int pending_count()
{
    EnterCriticalSection(&s_cs);
    int n = hm_count(s_map);
    LeaveCriticalSection(&s_cs);
    return n;
}
