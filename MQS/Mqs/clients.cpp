// clients.cpp - tabela povezanih procesa: HashMapa connId -> Client* pod jednim SRWLOCK-om.
#include "clients.h"
#include <stdlib.h>
#include "hash_map.h"
#include "protocol.h"

constexpr LONG NO_QUEUE = -1;

struct Client {
    int              connId;
    SOCKET           sock;
    CRITICAL_SECTION sendCs;                 // na soketu je istovremeno samo jedan okvir
    volatile LONG    refs;                   // tabela i svi koji trenutno koriste klijenta
    volatile LONG    queueId;                // pretplaceni red
};

static SRWLOCK       s_lock = SRWLOCK_INIT;
static HashMap* s_table = NULL;
static volatile LONG s_lastConnId = 0;       // connId se nikad ne ponavlja

bool clients_init()
{
    if (s_table == NULL)
        s_table = hm_create((int)sizeof(int), 64);
    return s_table != NULL;
}

void clients_destroy()
{
    ClientInfo list[MAX_CLIENTS] = {};
    int count = clients_snapshot(list, MAX_CLIENTS);
    for (int i = 0; i < count; ++i)
        clients_remove(list[i].connId);

    hm_destroy(s_table);
    s_table = NULL;
}

int clients_add(SOCKET s)
{
    if (s_table == NULL)
        return 0;

    Client* c = (Client*)calloc(1, sizeof(Client));
    if (c == NULL)
        return 0;
    int connId = (int)InterlockedIncrement(&s_lastConnId);
    c->connId = connId;
    c->sock = s;
    c->refs = 1;
    c->queueId = NO_QUEUE;
    InitializeCriticalSection(&c->sendCs);

    AcquireSRWLockExclusive(&s_lock);
    bool added = hm_count(s_table) < MAX_CLIENTS && hm_put(s_table, &connId, c);
    ReleaseSRWLockExclusive(&s_lock);

    if (!added) {
        DeleteCriticalSection(&c->sendCs);
        free(c);
        return 0;
    }
    return connId;
}

bool clients_remove(int connId)
{
    if (s_table == NULL)
        return false;

    AcquireSRWLockExclusive(&s_lock);
    Client* c = (Client*)hm_remove(s_table, &connId);
    ReleaseSRWLockExclusive(&s_lock);
    if (c == NULL)
        return false;

    shutdown(c->sock, SD_BOTH);              // radnik koji jos ima referencu vidi gresku pri slanju
    clients_release(c);                      // referenca tabele
    return true;
}

Client* clients_acquire(int connId)
{
    if (s_table == NULL)
        return NULL;

    AcquireSRWLockShared(&s_lock);
    Client* c = (Client*)hm_get(s_table, &connId);
    if (c != NULL)
        InterlockedIncrement(&c->refs);
    ReleaseSRWLockShared(&s_lock);
    return c;
}

void clients_release(Client* c)
{
    if (c != NULL && InterlockedDecrement(&c->refs) == 0) {
        closesocket(c->sock);
        DeleteCriticalSection(&c->sendCs);
        free(c);
    }
}

struct SnapshotCtx {
    ClientInfo* out;
    int         max;
    int         count;
};

static void snapshot_one(const void*, void* value, void* ctx)
{
    SnapshotCtx* s = (SnapshotCtx*)ctx;
    if (s->count < s->max) {
        const Client* c = (const Client*)value;
        s->out[s->count].connId = c->connId;
        s->out[s->count].sock = c->sock;
        ++s->count;
    }
}

int clients_snapshot(ClientInfo* out, int max)
{
    if (s_table == NULL || out == NULL || max <= 0)
        return 0;

    SnapshotCtx ctx = { out, max, 0 };
    AcquireSRWLockShared(&s_lock);
    hm_foreach(s_table, snapshot_one, &ctx);
    ReleaseSRWLockShared(&s_lock);
    return ctx.count;
}

bool client_send(Client* c, uint32_t type, const void* body, uint32_t bodyLen,
    const void* data, uint32_t dataLen)
{
    EnterCriticalSection(&c->sendCs);
    bool ok = frame_send(c->sock, type, body, bodyLen, data, dataLen);
    LeaveCriticalSection(&c->sendCs);

    // Neuspelo slanje moze da ostavi pola okvira na vezi; prekidom veze to postaje vidljivo TK-u.
    if (!ok)
        shutdown(c->sock, SD_BOTH);
    return ok;
}

void clients_set_subscription(int connId, int queueId)
{
    Client* c = clients_acquire(connId);
    if (c == NULL)
        return;
    InterlockedExchange(&c->queueId, queueId);
    clients_release(c);
}

int clients_get_subscription(int connId)
{
    Client* c = clients_acquire(connId);
    if (c == NULL)
        return (int)NO_QUEUE;
    int queueId = (int)InterlockedExchangeAdd(&c->queueId, 0);
    clients_release(c);
    return queueId;
}

// shutdown sam ne mora da prekine slanje koje je vec blokirano u drugoj niti (radnik ceka proces koji ne cita), pa se otkazuju i zahtevi u toku na tom soketu.
static void shutdown_one(const void*, void* value, void*)
{
    SOCKET s = ((const Client*)value)->sock;
    shutdown(s, SD_BOTH);
    CancelIoEx((HANDLE)s, NULL);
}

void clients_shutdown_all()
{
    if (s_table == NULL)
        return;
    AcquireSRWLockShared(&s_lock);
    hm_foreach(s_table, shutdown_one, NULL);
    ReleaseSRWLockShared(&s_lock);
}