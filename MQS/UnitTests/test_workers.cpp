// test_workers.cpp - testovi radnika. Klijenti i redovi su probni (WorkerDeps); proces na
// drugoj strani veze je ili sirovi soket ili prava biblioteka MqsClient preko loopback veze.
#include <stdlib.h>
#include <string.h>
#include "common.h"
#include "net.h"
#include "protocol.h"
#include "buffer_pool.h"
#include "ring_buffer.h"
#include "workers.h"
#include "mqs_client.h"
#include "test_util.h"

constexpr int POOL_SIZE = 2048;
constexpr int Q_TEST = 5;
constexpr int Q_UNKNOWN = 8;           // probni servis na SEND odgovara sa R_UNKNOWN_QUEUE
constexpr int CONN = 1;                // connId procesa u probnoj tabeli
constexpr int DEAD_TOTAL = 250;
constexpr int DEAD_FIRST_ID = 1000;
constexpr int POSTERS = 4;
constexpr int PER_POSTER = 250;        // po jedno obavestenje i jedna isporuka
constexpr int TOTAL_DELIVERIES = POSTERS * PER_POSTER;

static void fill_payload(char* p, int id, int size)
{
    for (int i = 0; i < size; ++i)
        p[i] = (char)(id + i * 7);
}

static bool payload_ok(const char* p, int id, int size)
{
    for (int i = 0; i < size; ++i)
        if (p[i] != (char)(id + i * 7))
            return false;
    return true;
}

static int msg_size(int id)
{
    return (id * 37) % (MAX_MESSAGE_SIZE + 1);
}

static int dead_size(int i)
{
    return (i * 13) % (MAX_MESSAGE_SIZE + 1);
}

static bool wait_until(volatile LONG* v, LONG target, int ms)
{
    DWORD t0 = GetTickCount();
    while (*v < target) {
        if (GetTickCount() - t0 > (DWORD)ms)
            return false;
        Sleep(2);
    }
    return true;
}

static bool wait_pool(int target, int ms)
{
    DWORD t0 = GetTickCount();
    while (pool_free_count() != target) {
        if (GetTickCount() - t0 > (DWORD)ms)
            return false;
        Sleep(2);
    }
    return true;
}

//  probni klijenti

constexpr int MAX_FAKE_CLIENTS = 4;

struct FakeClient {
    int              connId;
    SOCKET           sock;
    volatile LONG    refs;             // 1 = tabela
    CRITICAL_SECTION sendCs;
    bool             used;
};

static FakeClient       g_table[MAX_FAKE_CLIENTS];
static CRITICAL_SECTION g_tableCs;
static volatile LONG    g_acquireCalls;    // svi pozivi, i oni koji vrate NULL
static volatile LONG    g_acquired;
static volatile LONG    g_released;
static volatile LONG    g_sendCalls;
static HANDLE           g_gate;            // ako nije NULL, slanje ceka na njega
static volatile LONG    g_gated;           // koliko ih trenutno ceka na g_gate

static Client* fake_acquire(int connId)
{
    InterlockedIncrement(&g_acquireCalls);
    FakeClient* found = NULL;
    EnterCriticalSection(&g_tableCs);
    for (int i = 0; i < MAX_FAKE_CLIENTS; ++i) {
        if (g_table[i].used && g_table[i].connId == connId) {
            found = &g_table[i];
            InterlockedIncrement(&found->refs);
        }
    }
    LeaveCriticalSection(&g_tableCs);
    if (found != NULL)
        InterlockedIncrement(&g_acquired);
    return (Client*)found;
}

static void fake_release(Client* c)
{
    FakeClient* f = (FakeClient*)c;
    InterlockedDecrement(&f->refs);
    InterlockedIncrement(&g_released);
}

static bool fake_send(Client* c, uint32_t type, const void* body, uint32_t bodyLen,
    const void* data, uint32_t dataLen)
{
    FakeClient* f = (FakeClient*)c;
    InterlockedIncrement(&g_sendCalls);
    if (g_gate != NULL) {
        InterlockedIncrement(&g_gated);
        WaitForSingleObject(g_gate, INFINITE);
    }
    EnterCriticalSection(&f->sendCs);
    bool ok = frame_send(f->sock, type, body, bodyLen, data, dataLen);
    LeaveCriticalSection(&f->sendCs);
    return ok;
}

static void table_add(int connId, SOCKET s)
{
    FakeClient* c = &g_table[connId - 1];
    c->connId = connId;
    c->sock = s;
    c->refs = 1;
    InitializeCriticalSection(&c->sendCs);
    EnterCriticalSection(&g_tableCs);
    c->used = true;
    LeaveCriticalSection(&g_tableCs);
}

static void table_remove(int connId)
{
    FakeClient* c = &g_table[connId - 1];
    EnterCriticalSection(&g_tableCs);
    bool wasUsed = c->used;
    c->used = false;
    LeaveCriticalSection(&g_tableCs);
    if (wasUsed)
        DeleteCriticalSection(&c->sendCs);
}

//  probni red

struct FakeQueue {
    CRITICAL_SECTION cs;
    int conn;                          // pretplatnik
    int next, last;                    // poruke koje cekaju: next..last
    int takeCalls;
    int failedCount;
    int failedQueue[16];
    int failedMsg[16];
};

static FakeQueue g_q;

static bool fake_take(int, int* conn, int* messageId, MsgBlock** block)
{
    bool ok = false;
    EnterCriticalSection(&g_q.cs);
    ++g_q.takeCalls;
    if (g_q.next <= g_q.last) {
        MsgBlock* b = pool_acquire();
        if (b != NULL) {
            int id = g_q.next++;
            b->size = msg_size(id);
            fill_payload(b->data, id, b->size);
            *conn = g_q.conn;
            *messageId = id;
            *block = b;
            ok = true;
        }
    }
    LeaveCriticalSection(&g_q.cs);
    return ok;
}

static void fake_failed(int queueId, int messageId)
{
    EnterCriticalSection(&g_q.cs);
    if (g_q.failedCount < 16) {
        g_q.failedQueue[g_q.failedCount] = queueId;
        g_q.failedMsg[g_q.failedCount] = messageId;
    }
    ++g_q.failedCount;
    LeaveCriticalSection(&g_q.cs);
}

static int q_failed_count()
{
    EnterCriticalSection(&g_q.cs);
    int n = g_q.failedCount;
    LeaveCriticalSection(&g_q.cs);
    return n;
}

static int q_take_calls()
{
    EnterCriticalSection(&g_q.cs);
    int n = g_q.takeCalls;
    LeaveCriticalSection(&g_q.cs);
    return n;
}

static bool wait_failed(int target, int ms)
{
    DWORD t0 = GetTickCount();
    while (q_failed_count() < target) {
        if (GetTickCount() - t0 > (DWORD)ms)
            return false;
        Sleep(2);
    }
    return true;
}

static bool wait_takes(int target, int ms)
{
    DWORD t0 = GetTickCount();
    while (q_take_calls() < target) {
        if (GetTickCount() - t0 > (DWORD)ms)
            return false;
        Sleep(2);
    }
    return true;
}

static WorkerDeps fake_deps()
{
    WorkerDeps d = {};
    d.clientAcquire = fake_acquire;
    d.clientRelease = fake_release;
    d.clientSend = fake_send;
    d.queueTake = fake_take;
    d.queueFailed = fake_failed;
    return d;
}

static void fake_reset()
{
    for (int i = 0; i < MAX_FAKE_CLIENTS; ++i)
        memset(&g_table[i], 0, sizeof(FakeClient));
    g_acquireCalls = g_acquired = g_released = g_sendCalls = 0;
    g_gate = NULL;
    g_gated = 0;
    g_q.conn = 0;
    g_q.next = 1;                      // next > last: red je prazan
    g_q.last = 0;
    g_q.takeCalls = 0;
    g_q.failedCount = 0;
}

//  poslovi i okruzenje

static Job result_job(int connId, int reqType, int queueId, int messageId, int code)
{
    Job j = {};
    j.kind = JOB_RESULT;
    j.connId = connId;
    j.reqType = reqType;
    j.queueId = queueId;
    j.messageId = messageId;
    j.code = code;
    return j;
}

static Job notify_job(int connId, int queueId, int messageId, int status)
{
    Job j = {};
    j.kind = JOB_NOTIFY;
    j.connId = connId;
    j.queueId = queueId;
    j.messageId = messageId;
    j.code = status;
    return j;
}

static Job deliver_job(int queueId)
{
    Job j = {};
    j.kind = JOB_DELIVER;
    j.queueId = queueId;
    return j;
}

static Job dead_job(int connId, int queueId, DeadSnapshot* snap)
{
    Job j = {};
    j.kind = JOB_DEAD;
    j.connId = connId;
    j.queueId = queueId;
    j.dead = snap;
    return j;
}

static DeadSnapshot* make_snapshot(int count)
{
    DeadSnapshot* s = dead_snapshot_create(count);
    if (s == NULL)
        return NULL;
    for (int i = 0; i < count; ++i) {
        MsgBlock* b = pool_acquire();
        if (b == NULL) {
            dead_snapshot_release(s);
            return NULL;
        }
        b->size = dead_size(i);
        fill_payload(b->data, DEAD_FIRST_ID + i, b->size);
        s->items[i].messageId = DEAD_FIRST_ID + i;
        s->items[i].block = b;
    }
    return s;
}

struct Env {
    Ring* jobs;
    int   baseFree;
};

static bool env_start(Env* e)
{
    fake_reset();
    e->jobs = NULL;
    e->baseFree = 0;
    if (!pool_init(POOL_SIZE))
        return false;
    e->baseFree = pool_free_count();
    e->jobs = ring_create(sizeof(Job), 64, 4096);
    if (e->jobs == NULL || !workers_start(e->jobs, fake_deps())) {
        ring_destroy(e->jobs, job_drop);
        e->jobs = NULL;
        pool_destroy();
        return false;
    }
    return true;
}

// Gasi radnike kao servis: zatvara red, saceka niti, pa oslobodi sta je ostalo u redu.
static void env_stop(Env* e)
{
    HANDLE h[WORKER_COUNT] = {};
    int n = workers_handles(h, WORKER_COUNT);
    workers_wake();
    CHECK(WaitForMultipleObjects((DWORD)n, h, TRUE, 5000) == WAIT_OBJECT_0);
    workers_destroy();
    ring_destroy(e->jobs, job_drop);
    CHECK(pool_free_count() == e->baseFree);
    pool_destroy();
}

// Dva povezana soketa: radnici pisu u a, test cita iz b.
static bool open_pair(SOCKET* a, SOCKET* b)
{
    SOCKET listener = net_listen("127.0.0.1", 0, 1);
    if (listener == INVALID_SOCKET)
        return false;
    SOCKET client = net_connect("127.0.0.1", net_local_port(listener));
    SOCKET server = client == INVALID_SOCKET ? INVALID_SOCKET : accept(listener, NULL, NULL);
    closesocket(listener);
    if (client == INVALID_SOCKET || server == INVALID_SOCKET) {
        if (client != INVALID_SOCKET)
            closesocket(client);
        if (server != INVALID_SOCKET)
            closesocket(server);
        return false;
    }
    net_set_nodelay(server);               // kao i kod servisa: bez cekanja na potvrdu prethodnog okvira
    *a = server;
    *b = client;
    return true;
}

static bool next_header(SOCKET s, FrameHeader* h)
{
    return net_wait_readable(s, 5000) == 1 && frame_read_header(s, h);
}

//  pokretanje i gasenje

static void test_workers_lifecycle()
{
    for (int round = 0; round < 3; ++round) {
        Env env = {};
        CHECK(env_start(&env));

        HANDLE h[16] = {};
        int n = workers_handles(h, 16);
        CHECK(n == WORKER_COUNT);
        HANDLE two[2] = {};
        CHECK(workers_handles(two, 2) == 2);
        CHECK(!workers_start(env.jobs, fake_deps()));          // vec su pokrenuti

        DWORD t0 = GetTickCount();
        workers_wake();
        CHECK(WaitForMultipleObjects((DWORD)n, h, TRUE, 2000) == WAIT_OBJECT_0);
        CHECK(GetTickCount() - t0 < 500);
        workers_destroy();
        CHECK(workers_handles(h, 16) == 0);

        // Posle gasenja posao ne moze u red, a snapshot se ipak oslobadja.
        job_post(dead_job(CONN, Q_TEST, make_snapshot(20)));
        CHECK(pool_free_count() == env.baseFree);

        ring_destroy(env.jobs, job_drop);
        pool_destroy();
    }

    CHECK(pool_init(8));
    Ring* jobs = ring_create(sizeof(Job), 8, 8);
    WorkerDeps none = {};
    CHECK(!workers_start(NULL, fake_deps()));
    CHECK(!workers_start(jobs, none));
    WorkerDeps partial = fake_deps();
    partial.queueFailed = NULL;
    CHECK(!workers_start(jobs, partial));
    CHECK(workers_handles(NULL, 0) == 0);
    ring_destroy(jobs, job_drop);
    pool_destroy();
}

// Radnici zaglavljeni u slanju ne spreciavaju gasenje, a posao koji je ostao u redu
// ne zadrzava blokove.
static void test_workers_leftover_jobs()
{
    Env env = {};
    CHECK(env_start(&env));
    SOCKET a = INVALID_SOCKET, b = INVALID_SOCKET;
    CHECK(open_pair(&a, &b));
    table_add(CONN, a);

    g_gate = CreateEvent(NULL, TRUE, FALSE, NULL);
    for (int i = 0; i < WORKER_COUNT; ++i)
        job_post(result_job(CONN, REQ_SEND, Q_TEST, i, R_OK));
    CHECK(wait_until(&g_gated, WORKER_COUNT, 5000));           // svi radnici stoje u slanju

    for (int i = 0; i < 20; ++i)
        job_post(dead_job(CONN, Q_TEST, make_snapshot(5)));
    CHECK(pool_free_count() == env.baseFree - 100);

    workers_wake();
    SetEvent(g_gate);
    env_stop(&env);
    CHECK(g_sendCalls == WORKER_COUNT);                        // ostali poslovi nikad nisu izvrseni

    int received = 0;
    FrameHeader hd = {};
    while (received < WORKER_COUNT && next_header(b, &hd) && hd.type == F_RESULT) {
        int rt = 0, q = 0, m = 0, code = 0;
        if (!proto_read_result(b, hd.length, &rt, &q, &m, &code))
            break;
        ++received;
    }
    CHECK(received == WORKER_COUNT);

    CHECK(g_acquired == g_released);
    CHECK(g_table[CONN - 1].refs == 1);
    table_remove(CONN);
    CloseHandle(g_gate);
    g_gate = NULL;
    closesocket(a);
    closesocket(b);
}

//  sadrzaj okvira

static void check_dead_frames(SOCKET b, int total, int baseFree)
{
    job_post(dead_job(CONN, Q_TEST, make_snapshot(total)));
    int expectedFrames = total == 0 ? 1 : (total + DEAD_PART_SIZE - 1) / DEAD_PART_SIZE;
    int got = 0;
    int frames = 0;
    bool lastSeen = false;
    bool ok = true;
    while (!lastSeen && frames <= expectedFrames) {
        FrameHeader h = {};
        DeadPart part = {};
        if (!next_header(b, &h) || h.type != F_DEAD_LETTERS || !proto_read_dead_part(b, h.length, &part)) {
            ok = false;
            break;
        }
        ++frames;
        int expectCount = total - got < DEAD_PART_SIZE ? total - got : DEAD_PART_SIZE;
        if (part.queueId != Q_TEST || part.count != expectCount)
            ok = false;
        for (int i = 0; i < part.count; ++i) {
            int idx = got + i;
            const DeadLetterView& v = part.items[i];
            if (v.messageId != DEAD_FIRST_ID + idx || v.size != dead_size(idx) ||
                !payload_ok(v.data, v.messageId, v.size))
                ok = false;
        }
        got += part.count;
        if (part.last != (got == total))                       // oznaka kraja samo na poslednjem delu
            ok = false;
        lastSeen = part.last;
        proto_free_dead_part(&part);
    }
    CHECK(ok);
    CHECK(frames == expectedFrames);
    CHECK(got == total);
    CHECK(lastSeen);
    CHECK(wait_pool(baseFree, 2000));
}

static void test_workers_frames()
{
    Env env = {};
    CHECK(env_start(&env));
    SOCKET a = INVALID_SOCKET, b = INVALID_SOCKET;
    CHECK(open_pair(&a, &b));
    table_add(CONN, a);
    FrameHeader h = {};

    // RESULT
    job_post(result_job(CONN, REQ_SEND, 7, 42, R_DUPLICATE));
    CHECK(next_header(b, &h) && h.type == F_RESULT);
    int reqType = 0, q = 0, m = 0, code = 0;
    CHECK(proto_read_result(b, h.length, &reqType, &q, &m, &code));
    CHECK(reqType == REQ_SEND && q == 7 && m == 42 && code == R_DUPLICATE);

    // NOTIFY
    job_post(notify_job(CONN, 9, 1234567, N_FAILED));
    CHECK(next_header(b, &h) && h.type == F_NOTIFY);
    int status = 0;
    CHECK(proto_read_notify(b, h.length, &q, &m, &status));
    CHECK(q == 9 && m == 1234567 && status == N_FAILED);

    // DELIVER: sadrzaj stize neizmenjen, a blok se vraca u pool
    g_q.conn = CONN;
    g_q.next = 77;
    g_q.last = 77;
    job_post(deliver_job(Q_TEST));
    CHECK(next_header(b, &h) && h.type == F_DELIVER);
    char buf[MAX_MESSAGE_SIZE] = {};
    int size = 0;
    CHECK(proto_read_deliver(b, h.length, &q, &m, buf, sizeof(buf), &size));
    CHECK(q == Q_TEST && m == 77 && size == msg_size(77) && payload_ok(buf, 77, size));
    CHECK(wait_pool(env.baseFree, 2000));
    CHECK(q_failed_count() == 0);

    // DELIVER bez poruka u redu: nista se ne salje
    job_post(deliver_job(Q_TEST));
    CHECK(wait_takes(2, 2000));
    CHECK(net_wait_readable(b, 100) == 0);
    CHECK(q_failed_count() == 0);

    // DEAD: 250 poruka su tri okvira (100, 100, 50), a manji spiskovi manje
    check_dead_frames(b, DEAD_TOTAL, env.baseFree);
    check_dead_frames(b, 0, env.baseFree);
    check_dead_frames(b, 1, env.baseFree);
    check_dead_frames(b, DEAD_PART_SIZE - 1, env.baseFree);
    check_dead_frames(b, DEAD_PART_SIZE, env.baseFree);
    check_dead_frames(b, DEAD_PART_SIZE + 1, env.baseFree);

    // DEAD sa neispravnim blokom u drugom delu: prvi deo stize, pa RESULT sa greskom
    DeadSnapshot* bad = make_snapshot(DEAD_TOTAL);
    CHECK(bad != NULL);
    bad->items[150].block->size = MAX_MESSAGE_SIZE + 1;
    job_post(dead_job(CONN, Q_TEST, bad));
    DeadPart part = {};
    CHECK(next_header(b, &h) && h.type == F_DEAD_LETTERS);
    CHECK(proto_read_dead_part(b, h.length, &part));
    CHECK(part.count == DEAD_PART_SIZE && !part.last);
    proto_free_dead_part(&part);
    CHECK(next_header(b, &h) && h.type == F_RESULT);
    CHECK(proto_read_result(b, h.length, &reqType, &q, &m, &code));
    CHECK(reqType == REQ_GET_DEAD && q == Q_TEST && code == R_NO_BUFFER);
    CHECK(net_wait_readable(b, 100) == 0);
    CHECK(wait_pool(env.baseFree, 2000));

    env_stop(&env);
    CHECK(g_acquired == g_released);
    CHECK(g_table[CONN - 1].refs == 1);
    table_remove(CONN);
    closesocket(a);
    closesocket(b);
}

//  proces koji ne postoji ili ne prima

static void test_workers_missing_and_broken_clients()
{
    Env env = {};
    CHECK(env_start(&env));
    const int GONE = 3;                // nije u tabeli
    const int BROKEN = 2;              // u tabeli, ali soket ne radi
    table_add(BROKEN, INVALID_SOCKET);

    // Veza vise ne postoji: RESULT, NOTIFY i DEAD se odbacuju, a DELIVER vraca poruku u red.
    job_post(result_job(GONE, REQ_SEND, Q_TEST, 1, R_OK));
    job_post(notify_job(GONE, Q_TEST, 1, N_DELIVERED));
    job_post(dead_job(GONE, Q_TEST, make_snapshot(30)));
    g_q.conn = GONE;
    g_q.next = 10;
    g_q.last = 12;
    for (int i = 0; i < 3; ++i)
        job_post(deliver_job(Q_TEST));
    CHECK(wait_until(&g_acquireCalls, 6, 5000));
    CHECK(wait_failed(3, 5000));
    CHECK(wait_pool(env.baseFree, 2000));
    CHECK(g_acquired == 0 && g_released == 0);
    CHECK(g_sendCalls == 0);

    EnterCriticalSection(&g_q.cs);
    int failed[3] = { g_q.failedMsg[0], g_q.failedMsg[1], g_q.failedMsg[2] };
    int failedQ = g_q.failedQueue[0];
    LeaveCriticalSection(&g_q.cs);
    int seen[3] = {};
    for (int i = 0; i < 3; ++i)
        if (failed[i] >= 10 && failed[i] <= 12)
            ++seen[failed[i] - 10];
    CHECK(seen[0] == 1 && seen[1] == 1 && seen[2] == 1);       // svaka poruka tacno jednom
    CHECK(failedQ == Q_TEST);

    // Soket ne radi: slanje ne uspeva, poruka se vraca u red, a nista ne ostaje zadrzano.
    LONG acquiredBefore = g_acquired;
    job_post(result_job(BROKEN, REQ_SEND, Q_TEST, 1, R_OK));
    job_post(notify_job(BROKEN, Q_TEST, 1, N_DELIVERED));
    job_post(dead_job(BROKEN, Q_TEST, make_snapshot(250)));
    g_q.conn = BROKEN;
    g_q.next = 20;
    g_q.last = 20;
    job_post(deliver_job(Q_TEST));
    CHECK(wait_until(&g_released, acquiredBefore + 4, 5000));
    CHECK(wait_failed(4, 5000));
    CHECK(wait_pool(env.baseFree, 2000));
    CHECK(g_acquired == g_released);
    CHECK(g_table[BROKEN - 1].refs == 1);
    EnterCriticalSection(&g_q.cs);
    CHECK(g_q.failedMsg[3] == 20);
    LeaveCriticalSection(&g_q.cs);

    // Posao bez snapshot-a (greska pri pravljenju) ne rusi radnika.
    job_post(dead_job(BROKEN, Q_TEST, NULL));
    job_post(result_job(BROKEN, REQ_SEND, Q_TEST, 2, R_OK));
    CHECK(wait_until(&g_released, acquiredBefore + 5, 5000));

    env_stop(&env);
    table_remove(BROKEN);
}

//  prava biblioteka MqsClient

struct Srv {
    SOCKET        listener;
    SOCKET        conn;
    int           port;
    HANDLE        thread;
    volatile LONG subscribes;
    volatile LONG sends;
    volatile LONG sendErrors;
    volatile LONG confirms;
};

// Glumi TK i TD: cita zahteve procesa i radnicima zadaje poslove sa odgovorima.
static DWORD WINAPI srv_thread(LPVOID p)
{
    Srv* s = (Srv*)p;
    FrameHeader h = {};
    while (frame_read_header(s->conn, &h)) {
        bool ok = true;
        switch (h.type) {
        case F_SUBSCRIBE: {
            int q = 0;
            ok = proto_read_subscribe(s->conn, h.length, &q);
            if (ok) {
                InterlockedIncrement(&s->subscribes);
                job_post(result_job(CONN, REQ_SUBSCRIBE, q, 0, R_OK));
            }
            break;
        }
        case F_SEND: {
            int q = 0, m = 0;
            bool needAck = false;
            MsgBlock* b = NULL;
            ok = proto_read_send(s->conn, h.length, &q, &m, &needAck, &b);
            if (ok) {
                if (b == NULL || b->size != msg_size(m) || !payload_ok(b->data, m, b->size))
                    InterlockedIncrement(&s->sendErrors);
                block_release(b);
                InterlockedIncrement(&s->sends);
                job_post(result_job(CONN, REQ_SEND, q, m, q == Q_UNKNOWN ? R_UNKNOWN_QUEUE : R_OK));
            }
            break;
        }
        case F_GET_DEAD: {
            int q = 0;
            ok = proto_read_get_dead(s->conn, h.length, &q);
            if (ok)
                job_post(dead_job(CONN, q, make_snapshot(DEAD_TOTAL)));
            break;
        }
        case F_CONFIRM: {
            int q = 0, m = 0;
            ok = proto_read_confirm(s->conn, h.length, &q, &m);
            if (ok)
                InterlockedIncrement(&s->confirms);
            break;
        }
        default:
            ok = false;
        }
        if (!ok)
            break;
    }
    return 0;
}

static volatile LONG g_notifyCalls;
static volatile LONG g_notifySeen[POSTERS * 1000];
static volatile LONG g_notifyBad;
static volatile LONG g_deliverCalls;
static volatile LONG g_delivered[TOTAL_DELIVERIES + 1];
static volatile LONG g_deliverBad;

static int notify_status_for(int id)
{
    return (id % 1000) % 2 == 0 ? N_FAILED : N_DELIVERED;
}

static void on_notify(int queueId, int messageId, int status)
{
    if (queueId != Q_TEST || messageId < 0 || messageId >= POSTERS * 1000 ||
        status != notify_status_for(messageId))
        InterlockedIncrement(&g_notifyBad);
    else
        InterlockedIncrement(&g_notifySeen[messageId]);
    InterlockedIncrement(&g_notifyCalls);
}

static void on_message(int queueId, int messageId, const void* data, int size)
{
    if (queueId != Q_TEST || messageId < 1 || messageId > TOTAL_DELIVERIES ||
        size != msg_size(messageId) || !payload_ok((const char*)data, messageId, size))
        InterlockedIncrement(&g_deliverBad);
    else
        InterlockedIncrement(&g_delivered[messageId]);
    InterlockedIncrement(&g_deliverCalls);
}

static DWORD WINAPI poster_thread(LPVOID p)
{
    int t = (int)(uintptr_t)p;
    for (int i = 0; i < PER_POSTER; ++i) {
        job_post(notify_job(CONN, Q_TEST, t * 1000 + i, notify_status_for(t * 1000 + i)));
        job_post(deliver_job(Q_TEST));
    }
    return 0;
}

static bool check_dead_list(MqsDeadLetter* list, int count)
{
    if (count != DEAD_TOTAL)
        return false;
    for (int i = 0; i < count; ++i)
        if (list[i].messageId != DEAD_FIRST_ID + i || list[i].size != dead_size(i) ||
            !payload_ok((const char*)list[i].data, list[i].messageId, list[i].size))
            return false;
    return true;
}

static int send_numbered(int queueId, int messageId)
{
    char buf[MAX_MESSAGE_SIZE] = {};
    int size = msg_size(messageId);
    fill_payload(buf, messageId, size);
    return SendMessage(queueId, messageId, buf, size, false);
}

static void test_workers_with_client()
{
    memset((void*)g_notifySeen, 0, sizeof(g_notifySeen));
    memset((void*)g_delivered, 0, sizeof(g_delivered));
    g_notifyCalls = g_notifyBad = g_deliverCalls = g_deliverBad = 0;

    Env env = {};
    CHECK(env_start(&env));
    Srv srv = {};
    srv.conn = INVALID_SOCKET;
    srv.listener = net_listen("127.0.0.1", 0, 1);
    CHECK(srv.listener != INVALID_SOCKET);
    srv.port = net_local_port(srv.listener);
    CHECK(MqsConnect("127.0.0.1", srv.port));
    srv.conn = accept(srv.listener, NULL, NULL);
    CHECK(srv.conn != INVALID_SOCKET);
    net_set_nodelay(srv.conn);
    table_add(CONN, srv.conn);
    srv.thread = CreateThread(NULL, 0, srv_thread, &srv, 0, NULL);
    CHECK(srv.thread != NULL);

    // Odgovori: svaki zahtev dobija RESULT preko radnika.
    CHECK(MqsSubscribe(Q_TEST, on_message) == R_OK);
    MqsSetNotifyCallback(on_notify);
    for (int id = 1; id <= 20; ++id)
        CHECK(send_numbered(Q_TEST, id) == R_OK);
    CHECK(send_numbered(Q_UNKNOWN, 21) == R_UNKNOWN_QUEUE);
    CHECK(srv.subscribes == 1 && srv.sends == 21 && srv.sendErrors == 0);

    MqsDeadLetter* list = NULL;
    int count = -1;
    CHECK(GetDeadLetters(Q_TEST, &list, &count) == R_OK);
    CHECK(check_dead_list(list, count));
    MqsFreeDeadLetters(list, count);
    CHECK(wait_pool(env.baseFree, 2000));

    // Opterecenje: 1.000 obavestenja i 1.000 isporuka istovremeno iz cetiri niti, uz
    // zahteve koji stalno stizu na istu vezu. Okviri se ne smeju mesati.
    g_q.conn = CONN;
    g_q.next = 1;
    g_q.last = TOTAL_DELIVERIES;
    HANDLE posters[POSTERS] = {};
    for (int t = 0; t < POSTERS; ++t) {
        posters[t] = CreateThread(NULL, 0, poster_thread, (LPVOID)(uintptr_t)t, 0, NULL);
        CHECK(posters[t] != NULL);
    }
    for (int round = 0; round < 5; ++round) {
        list = NULL;
        count = -1;
        CHECK(GetDeadLetters(Q_TEST, &list, &count) == R_OK);
        CHECK(check_dead_list(list, count));
        MqsFreeDeadLetters(list, count);
        for (int k = 0; k < 10; ++k)
            CHECK(send_numbered(Q_TEST, 100 + round * 10 + k) == R_OK);
    }
    for (int t = 0; t < POSTERS; ++t) {
        if (posters[t] != NULL) {
            WaitForSingleObject(posters[t], 10000);
            CloseHandle(posters[t]);
        }
    }

    CHECK(wait_until(&g_notifyCalls, POSTERS * PER_POSTER, 10000));
    CHECK(wait_until(&g_deliverCalls, TOTAL_DELIVERIES, 10000));
    CHECK(wait_until(&srv.confirms, TOTAL_DELIVERIES, 10000));
    CHECK(g_notifyBad == 0 && g_deliverBad == 0);
    int notifyOnce = 1;
    for (int t = 0; t < POSTERS; ++t)
        for (int i = 0; i < PER_POSTER; ++i)
            if (g_notifySeen[t * 1000 + i] != 1)
                notifyOnce = 0;
    CHECK(notifyOnce);                                          // svako obavestenje tacno jednom
    int deliveredOnce = 1;
    for (int id = 1; id <= TOTAL_DELIVERIES; ++id)
        if (g_delivered[id] != 1)
            deliveredOnce = 0;
    CHECK(deliveredOnce);                                       // svaka poruka tacno jednom
    CHECK(srv.confirms == TOTAL_DELIVERIES);
    CHECK(srv.sendErrors == 0);
    CHECK(q_failed_count() == 0);

    CHECK(send_numbered(Q_TEST, 500) == R_OK);                  // veza je ispravna i posle opterecenja

    // Gasenje: prvo proces, pa nit servisa, pa radnici.
    MqsDisconnect();
    MqsSetNotifyCallback(NULL);
    if (srv.thread != NULL) {
        CHECK(WaitForSingleObject(srv.thread, 5000) == WAIT_OBJECT_0);
        CloseHandle(srv.thread);
    }
    env_stop(&env);
    CHECK(g_acquired == g_released);
    CHECK(g_table[CONN - 1].refs == 1);
    table_remove(CONN);
    if (srv.conn != INVALID_SOCKET)
        closesocket(srv.conn);
    if (srv.listener != INVALID_SOCKET)
        closesocket(srv.listener);
}

void test_workers()
{
    CHECK(net_init());
    InitializeCriticalSection(&g_tableCs);
    InitializeCriticalSection(&g_q.cs);

    test_workers_lifecycle();
    test_workers_leftover_jobs();
    test_workers_frames();
    test_workers_missing_and_broken_clients();
    test_workers_with_client();

    DeleteCriticalSection(&g_q.cs);
    DeleteCriticalSection(&g_tableCs);
    net_cleanup();
}