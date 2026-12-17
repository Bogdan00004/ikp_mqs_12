// test_testapp.cpp - testovi komandi probne aplikacije.
// TK, radnici i tabela klijenata su pravi, a zahteve iz RQ obradjuje probna nit sa redovima u
// memoriji (umesto TD-a). Procese koji rade istovremeno u jednoj proveri (primalac i posiljalac)
// pokrece TestApp.exe, jer biblioteka MqsClient drzi samo jednu vezu po procesu.
#include <stdlib.h>
#include <string.h>
#include "common.h"
#include "buffer_pool.h"
#include "clients.h"
#include "mqs_client.h"
#include "net.h"
#include "protocol.h"
#include "ring_buffer.h"
#include "test_util.h"
#include "../TestApp/testapp.h"
#include "tk.h"
#include "workers.h"

constexpr int TEST_POOL_BLOCKS = 4096;

// Redovi probnog servisa.
constexpr int Q_A = 1;                 // postoji
constexpr int Q_B = 2;                 // postoji
constexpr int Q_SMALL = 3;             // prima najvise SMALL_LIMIT poruka
constexpr int Q_NONE = 9;              // ne postoji
constexpr int QUEUE_SLOTS = 4;
constexpr int MAX_PENDING = 512;
constexpr int MAX_DEAD = 256;
constexpr int SMALL_LIMIT = 5;
constexpr int STRAY_NOTIFY_ID = 8000;      // uz poruku sa potvrdom i ovim messageId stize i obavestenje za poruku koja nije poslata
constexpr int UNDELIVERABLE_ID = 9000;     // poruka sa potvrdom i ovim ili vecim messageId nikad ne stize do primaoca

//  probni redovi

struct MemEntry {
    int       messageId;
    int       senderConn;
    bool      needAck;
    MsgBlock* block;
};

struct MemQueue {
    bool     exists;
    int      limit;
    int      subscriber;
    bool     inFlight;
    int      count;
    MemEntry pending[MAX_PENDING];
    int      deadCount;
    DeadItem dead[MAX_DEAD];
};

static MemQueue         s_queues[QUEUE_SLOTS];
static CRITICAL_SECTION s_cs;
static bool             s_csReady = false;
static HANDLE           s_td = NULL;

static MemQueue* find_queue(int queueId)
{
    if (queueId < 1 || queueId >= QUEUE_SLOTS || !s_queues[queueId].exists)
        return NULL;
    return &s_queues[queueId];
}

static void reset_queues()
{
    for (int i = 0; i < QUEUE_SLOTS; ++i) {
        MemQueue& q = s_queues[i];
        for (int k = 0; k < q.count; ++k)
            block_release(q.pending[k].block);
        for (int k = 0; k < q.deadCount; ++k)
            block_release(q.dead[k].block);
        memset(&q, 0, sizeof(q));
    }
    s_queues[Q_A].exists = true;
    s_queues[Q_A].limit = MAX_PENDING;
    s_queues[Q_B].exists = true;
    s_queues[Q_B].limit = MAX_PENDING;
    s_queues[Q_SMALL].exists = true;
    s_queues[Q_SMALL].limit = SMALL_LIMIT;
}

static bool add_dead(int queueId, int messageId, int size, bool corrupt = false)
{
    EnterCriticalSection(&s_cs);
    MemQueue* q = find_queue(queueId);
    MsgBlock* b = pool_acquire();
    bool ok = q != NULL && b != NULL && q->deadCount < MAX_DEAD;
    if (ok) {
        b->size = size;
        testapp_fill(b->data, messageId, size);
        if (corrupt && size > 0)
            b->data[size - 1] ^= 1;
        q->dead[q->deadCount].messageId = messageId;
        q->dead[q->deadCount].block = b;
        ++q->deadCount;
    } else if (b != NULL) {
        block_release(b);
    }
    LeaveCriticalSection(&s_cs);
    return ok;
}

static int pending_count(int queueId)
{
    EnterCriticalSection(&s_cs);
    MemQueue* q = find_queue(queueId);
    int n = q != NULL ? q->count : -1;
    LeaveCriticalSection(&s_cs);
    return n;
}

static int subscriber_of(int queueId)
{
    EnterCriticalSection(&s_cs);
    MemQueue* q = find_queue(queueId);
    int conn = q != NULL ? q->subscriber : -1;
    LeaveCriticalSection(&s_cs);
    return conn;
}

static bool wait_subscriber(int queueId, bool wanted, int ms)
{
    DWORD t0 = GetTickCount();
    while ((subscriber_of(queueId) > 0) != wanted) {
        if (GetTickCount() - t0 > (DWORD)ms)
            return false;
        Sleep(5);
    }
    return true;
}

// Zavisnosti radnika.
static bool fake_take(int queueId, int* conn, int* messageId, MsgBlock** block)
{
    bool ok = false;
    EnterCriticalSection(&s_cs);
    MemQueue* q = find_queue(queueId);
    if (q != NULL && q->subscriber != 0 && !q->inFlight && q->count > 0) {
        q->inFlight = true;
        *conn = q->subscriber;
        *messageId = q->pending[0].messageId;
        *block = q->pending[0].block;
        block_addref(*block);
        ok = true;
    }
    LeaveCriticalSection(&s_cs);
    return ok;
}

static void fake_failed(int queueId, int)
{
    EnterCriticalSection(&s_cs);
    MemQueue* q = find_queue(queueId);
    if (q != NULL)
        q->inFlight = false;
    LeaveCriticalSection(&s_cs);
}

static void post_result(const Request& r, int code)
{
    Job j = {};
    j.kind = JOB_RESULT;
    j.connId = r.connId;
    j.queueId = r.queueId;
    j.messageId = r.messageId;
    j.code = code;
    j.reqType = r.type;
    job_post(j);
}

static void post_deliver(int queueId)
{
    Job j = {};
    j.kind = JOB_DELIVER;
    j.queueId = queueId;
    job_post(j);
}

static void post_notify(int connId, int queueId, int messageId, int status)
{
    Job j = {};
    j.kind = JOB_NOTIFY;
    j.connId = connId;
    j.queueId = queueId;
    j.messageId = messageId;
    j.code = status;
    job_post(j);
}

static void on_subscribe(const Request& r)
{
    int code = R_OK;
    EnterCriticalSection(&s_cs);
    MemQueue* q = find_queue(r.queueId);
    if (q == NULL) {
        code = R_UNKNOWN_QUEUE;
    } else if (q->subscriber != 0 || clients_get_subscription(r.connId) != -1) {
        code = R_ALREADY_SUBSCRIBED;
    } else {
        q->subscriber = r.connId;
        clients_set_subscription(r.connId, r.queueId);
    }
    LeaveCriticalSection(&s_cs);
    post_result(r, code);
    if (code == R_OK)
        post_deliver(r.queueId);
}

// Poruka sa potvrdom je duplikat dok prva kopija od istog procesa jos ceka.
static bool is_duplicate(const MemQueue* q, const Request& r)
{
    if (!r.needAck)
        return false;
    for (int i = 0; i < q->count; ++i)
        if (q->pending[i].needAck && q->pending[i].senderConn == r.connId && q->pending[i].messageId == r.messageId)
            return true;
    return false;
}

static void on_send(const Request& r)
{
    int code = R_OK;
    bool failed = false;
    EnterCriticalSection(&s_cs);
    MemQueue* q = find_queue(r.queueId);
    if (q == NULL) {
        code = R_UNKNOWN_QUEUE;
    } else if (is_duplicate(q, r)) {
        code = R_DUPLICATE;
    } else if (q->count >= q->limit) {
        code = R_NO_BUFFER;
    } else if (r.needAck && r.messageId >= UNDELIVERABLE_ID) {
        failed = true;
    } else {
        MemEntry& e = q->pending[q->count++];
        e.messageId = r.messageId;
        e.senderConn = r.connId;
        e.needAck = r.needAck;
        e.block = r.block;
    }
    LeaveCriticalSection(&s_cs);
    if (code != R_OK || failed)
        block_release(r.block);
    post_result(r, code);
    if (code == R_OK && r.needAck && r.messageId == STRAY_NOTIFY_ID)
        post_notify(r.connId, r.queueId, 77, N_DELIVERED);
    if (failed)
        post_notify(r.connId, r.queueId, r.messageId, N_FAILED);
    else if (code == R_OK)
        post_deliver(r.queueId);
}

static void on_confirm(const Request& r)
{
    MemEntry done = {};
    bool had = false;
    EnterCriticalSection(&s_cs);
    MemQueue* q = find_queue(r.queueId);
    if (q != NULL && q->inFlight && q->count > 0 && q->pending[0].messageId == r.messageId) {
        done = q->pending[0];
        memmove(q->pending, q->pending + 1, (size_t)(q->count - 1) * sizeof(MemEntry));
        --q->count;
        q->inFlight = false;
        had = true;
    }
    LeaveCriticalSection(&s_cs);
    if (!had)
        return;
    block_release(done.block);
    if (done.needAck)
        post_notify(done.senderConn, r.queueId, done.messageId, N_DELIVERED);
    post_deliver(r.queueId);
}

static void on_get_dead(const Request& r)
{
    int code = R_OK;
    DeadSnapshot* snap = NULL;
    EnterCriticalSection(&s_cs);
    MemQueue* q = find_queue(r.queueId);
    if (q == NULL) {
        code = R_UNKNOWN_QUEUE;
    } else {
        snap = dead_snapshot_create(q->deadCount);
        if (snap == NULL) {
            code = R_NO_BUFFER;
        } else {
            for (int i = 0; i < q->deadCount; ++i) {
                snap->items[i].messageId = q->dead[i].messageId;
                snap->items[i].block = q->dead[i].block;
                block_addref(snap->items[i].block);
            }
        }
    }
    LeaveCriticalSection(&s_cs);
    if (snap == NULL) {
        post_result(r, code);
        return;
    }
    Job j = {};
    j.kind = JOB_DEAD;
    j.connId = r.connId;
    j.queueId = r.queueId;
    j.dead = snap;
    job_post(j);
}

static void on_resend(const Request& r)
{
    int code = R_NOT_FOUND;
    EnterCriticalSection(&s_cs);
    MemQueue* q = find_queue(r.queueId);
    if (q == NULL) {
        code = R_UNKNOWN_QUEUE;
    } else {
        for (int i = 0; i < q->deadCount; ++i) {
            if (q->dead[i].messageId != r.messageId)
                continue;
            if (q->count >= q->limit) {
                code = R_NO_BUFFER;
                break;
            }
            MemEntry& e = q->pending[q->count++];
            e.messageId = r.messageId;
            e.senderConn = 0;
            e.needAck = false;
            e.block = q->dead[i].block;
            memmove(q->dead + i, q->dead + i + 1, (size_t)(q->deadCount - i - 1) * sizeof(DeadItem));
            --q->deadCount;
            code = R_OK;
            break;
        }
    }
    LeaveCriticalSection(&s_cs);
    post_result(r, code);
    if (code == R_OK)
        post_deliver(r.queueId);
}

static void on_client_gone(const Request& r)
{
    EnterCriticalSection(&s_cs);
    for (int i = 0; i < QUEUE_SLOTS; ++i) {
        if (s_queues[i].subscriber == r.connId) {
            s_queues[i].subscriber = 0;
            s_queues[i].inFlight = false;
        }
    }
    LeaveCriticalSection(&s_cs);
}

static DWORD WINAPI td_thread(LPVOID)
{
    Request r = {};
    while (ring_pop(g_rq, &r)) {
        switch (r.type) {
        case REQ_SUBSCRIBE:   on_subscribe(r);   break;
        case REQ_SEND:        on_send(r);        break;
        case REQ_CONFIRM:     on_confirm(r);     break;
        case REQ_GET_DEAD:    on_get_dead(r);    break;
        case REQ_RESEND:      on_resend(r);      break;
        case REQ_CLIENT_GONE: on_client_gone(r); break;
        }
        if (r.type != REQ_SEND && r.block != NULL)
            block_release(r.block);
    }
    return 0;
}

//  okruzenje

static bool env_start()
{
    if (!s_csReady) {
        InitializeCriticalSection(&s_cs);
        s_csReady = true;
    }
    g_shutdown = 0;
    memset(&g_cfg, 0, sizeof(g_cfg));                // port 0: sistem bira slobodan
    if (!net_init() || !pool_init(TEST_POOL_BLOCKS))
        return false;
    reset_queues();
    g_rq = ring_create((int)sizeof(Request), 64, 4096);
    g_jobs = ring_create((int)sizeof(Job), 64, 4096);
    if (g_rq == NULL || g_jobs == NULL || !clients_init())
        return false;

    WorkerDeps deps = {};
    deps.clientAcquire = clients_acquire;
    deps.clientRelease = clients_release;
    deps.clientSend = client_send;
    deps.queueTake = fake_take;
    deps.queueFailed = fake_failed;
    if (!workers_start(g_jobs, deps))
        return false;
    s_td = CreateThread(NULL, 0, td_thread, NULL, 0, NULL);
    return s_td != NULL && tk_start();
}

static void env_stop()
{
    InterlockedExchange(&g_shutdown, 1);
    clients_shutdown_all();
    if (g_rq != NULL)
        ring_close(g_rq);
    if (g_jobs != NULL)
        ring_close(g_jobs);
    tk_wake();
    workers_wake();

    HANDLE handles[16] = {};
    int count = tk_handles(handles, 16);
    count += workers_handles(handles + count, 16 - count);
    if (s_td != NULL)
        handles[count++] = s_td;
    CHECK(count == 2 + WORKER_COUNT);
    CHECK(WaitForMultipleObjects((DWORD)count, handles, TRUE, 5000) == WAIT_OBJECT_0);

    tk_destroy();
    workers_destroy();
    if (s_td != NULL)
        CloseHandle(s_td);
    s_td = NULL;
    clients_destroy();
    ring_destroy(g_rq, request_drop);
    ring_destroy(g_jobs, job_drop);
    g_rq = g_jobs = NULL;
    reset_queues();
    CHECK(pool_free_count() == TEST_POOL_BLOCKS);    // nijedan blok nije ostao zadrzan
    pool_destroy();
    net_cleanup();
}

//  procesi

static bool exe_path(char* out, int cap)
{
    char me[512] = {};
    if (GetModuleFileNameA(NULL, me, sizeof(me)) == 0)
        return false;
    int cut = -1;
    for (int i = 0; me[i] != '\0'; ++i)
        if (me[i] == '\\' || me[i] == '/')
            cut = i;
    return snprintf(out, (size_t)cap, "%.*sTestApp.exe", cut + 1, me) < cap;
}

static FILE* start_child(const char* args)
{
    char path[512] = {};
    char cmd[1024] = {};
    if (!exe_path(path, sizeof(path)))
        return NULL;
    // Spoljni navodnici: cmd /c skida prvi i poslednji, pa putanja moze da ima razmake.
    snprintf(cmd, sizeof(cmd), "\"\"%s\" %s 2>&1\"", path, args);
    return _popen(cmd, "r");
}

// Cita izlaz do kraja procesa; vraca izlazni kod ili -1.
static int finish_child(FILE* f, char* out, int cap)
{
    int len = 0;
    char line[512] = {};
    out[0] = '\0';
    while (fgets(line, sizeof(line), f) != NULL) {
        int n = (int)strlen(line);
        if (len + n < cap) {
            memcpy(out + len, line, (size_t)n);
            len += n;
            out[len] = '\0';
        }
    }
    return _pclose(f);
}

static int run_child(const char* args, char* out, int cap)
{
    FILE* f = start_child(args);
    if (f == NULL) {
        out[0] = '\0';
        return -1;
    }
    return finish_child(f, out, cap);
}

static bool has(const char* text, const char* part)
{
    return strstr(text, part) != NULL;
}

// Vrednost iz linije oblika "...kljuc=123": -1 ako kljuca nema.
static long long field(const char* text, const char* key)
{
    const char* p = strstr(text, key);
    if (p == NULL)
        return -1;
    return strtoll(p + strlen(key), NULL, 10);
}

static int closed_port()
{
    SOCKET s = net_listen("127.0.0.1", 0, 1);
    int port = s != INVALID_SOCKET ? net_local_port(s) : -1;
    if (s != INVALID_SOCKET)
        closesocket(s);
    return port;
}

//  pomocne za komande

static SenderArgs sender_args(int queueId, int count, int size, bool needAck, int firstId)
{
    SenderArgs a = {};
    a.port = tk_local_port();
    a.queueId = queueId;
    a.count = count;
    a.size = size;
    a.needAck = needAck;
    a.firstId = firstId;
    a.waitMs = 2000;
    return a;
}

static ReceiverArgs receiver_args(int queueId, int expected)
{
    ReceiverArgs a = {};
    a.port = tk_local_port();
    a.queueId = queueId;
    a.expected = expected;
    a.idleMs = 1000;
    a.totalMs = 20000;
    return a;
}

static void check_clean(const ReceiverReport& r, int received, int distinct, int disordered = 0)
{
    CHECK(r.connected);
    CHECK(r.subscribeCode == R_OK);
    CHECK(r.received == received);
    CHECK(r.distinct == distinct);
    CHECK(r.duplicates == received - distinct);
    CHECK(r.disordered == disordered);
    CHECK(r.corrupted == 0);
    CHECK(r.outOfRange == 0);
    CHECK(r.elapsedMs < 10000);                      // zavrsava se po broju poruka, ne po isteku vremena
}

//  provere

static void test_payload_and_format()
{
    char buf[MAX_MESSAGE_SIZE + 1] = {};
    int sizes[] = { 0, 1, 7, 1024 };
    for (int s : sizes) {
        testapp_fill(buf, 12345, s);
        CHECK(testapp_check(buf, 12345, s));
        CHECK(s == 0 || !testapp_check(buf, 12346, s));
    }
    testapp_fill(buf, 5, 100);
    buf[99] ^= 1;
    CHECK(!testapp_check(buf, 5, 100));

    CHECK(strcmp(testapp_code_name(R_OK), "ok") == 0);
    CHECK(strcmp(testapp_code_name(R_UNKNOWN_QUEUE), "unknown_queue") == 0);
    CHECK(strcmp(testapp_code_name(R_TOO_BIG), "too_big") == 0);
    CHECK(strcmp(testapp_code_name(R_DUPLICATE), "duplicate") == 0);
    CHECK(strcmp(testapp_code_name(R_NO_BUFFER), "no_buffer") == 0);
    CHECK(strcmp(testapp_code_name(R_NOT_FOUND), "not_found") == 0);
    CHECK(strcmp(testapp_code_name(R_ALREADY_SUBSCRIBED), "already_subscribed") == 0);
    CHECK(strcmp(testapp_code_name(R_LINK_DOWN), "link_down") == 0);
    CHECK(strcmp(testapp_code_name(MQS_ERR_CONNECTION), "greska_veze") == 0);
    CHECK(strcmp(testapp_code_name(MQS_ERR_TIMEOUT), "isteklo") == 0);
    CHECK(strcmp(testapp_code_name(MQS_ERR_ARGUMENT), "neispravno") == 0);
    CHECK(strcmp(testapp_code_name(1000), "nepoznato") == 0);

    // Izlazne linije koriste skriptovi scenarija, pa im se oblik proverava u celini.
    char line[512] = {};
    SenderReport s = {};
    s.sent = 10;
    s.codes[R_OK] = 7;
    s.codes[R_DUPLICATE] = 2;
    s.codes[R_TOO_BIG] = 1;
    s.timeouts = 3;
    s.delivered = 6;
    s.failed = 1;
    s.unexpectedNotify = 4;
    s.minNotifyMs = 0xFFFFFFFF;
    s.elapsedMs = 250;
    testapp_format_sender(s, line, sizeof(line));
    CHECK(strcmp(line,
        "SENDER poslato=10 ok=7 unknown_queue=0 too_big=1 duplicate=2 no_buffer=0 not_found=0 "
        "already_subscribed=0 link_down=0 greska_veze=0 isteklo=3 neispravno=0 ostalo=0 "
        "delivered=6 failed=1 neocekivano=4 notify_min_ms=-1 ms=250") == 0);
    s.minNotifyMs = 42;
    testapp_format_sender(s, line, sizeof(line));
    CHECK(has(line, "notify_min_ms=42 ms=250"));

    ReceiverReport r = {};
    r.subscribeCode = R_ALREADY_SUBSCRIBED;
    r.received = 9;
    r.distinct = 8;
    r.duplicates = 1;
    r.disordered = 2;
    r.corrupted = 3;
    r.outOfRange = 4;
    r.elapsedMs = 77;
    testapp_format_receiver(r, line, sizeof(line));
    CHECK(strcmp(line,
        "RECEIVER pretplata=already_subscribed primljeno=9 razlicitih=8 duplikata=1 neuredno=2 ostecenih=3 "
        "van_opsega=4 ms=77") == 0);

    DeadReport d = {};
    d.code = R_OK;
    d.count = 5;
    d.corrupted = 1;
    testapp_format_dead(3, d, line, sizeof(line));
    CHECK(strcmp(line, "DEAD red=3 kod=ok broj=5 ostecenih=1") == 0);

    // Linije merenja cita program za stress test.
    s.retries = 3;
    s.firstSendUs = 5000000000LL;
    s.lastSendUs = 6000000000LL;
    s.lastNotifyUs = 7000000000LL;
    testapp_format_sender_timing(s, line, sizeof(line));
    CHECK(strcmp(line,
        "MERENJE prvo_slanje_us=5000000000 poslednje_slanje_us=6000000000 poslednje_obavestenje_us=7000000000 "
        "ponovljeno=3") == 0);
    r.firstUs = 8000000000LL;
    r.lastUs = 9000000000LL;
    testapp_format_receiver_timing(r, line, sizeof(line));
    CHECK(strcmp(line, "MERENJE prvo_us=8000000000 poslednje_us=9000000000") == 0);
}

static void test_sender_receiver()
{
    CHECK(env_start());

    SenderReport s = {};
    CHECK(testapp_send(sender_args(Q_A, 100, 128, false, 1), &s));
    CHECK(s.connected);
    CHECK(s.sent == 100);
    CHECK(s.codes[R_OK] == 100);
    CHECK(s.connErrors + s.timeouts + s.argErrors + s.otherCodes == 0);
    CHECK(s.expectedNotify == 0 && s.delivered == 0 && s.failed == 0 && s.unexpectedNotify == 0);
    CHECK(s.minNotifyMs == 0xFFFFFFFF);
    CHECK(s.retries == 0);
    CHECK(s.firstSendUs > 0 && s.lastSendUs >= s.firstSendUs && s.lastNotifyUs == 0);
    CHECK(pending_count(Q_A) == 100);

    ReceiverReport r = {};
    CHECK(testapp_receive(receiver_args(Q_A, 100), &r));
    check_clean(r, 100, 100);
    CHECK(r.firstUs >= s.lastSendUs && r.lastUs >= r.firstUs);     // primalac se pretplatio kad je slanje zavrseno
    CHECK(pending_count(Q_A) == 0);
    CHECK(wait_subscriber(Q_A, false, 2000));        // veza je zatvorena, pretplata je skinuta

    // Jedna poruka: prvo i poslednje vreme primaoca su isti trenutak.
    CHECK(testapp_send(sender_args(Q_A, 1, 16, false, 500), &s) && s.codes[R_OK] == 1);
    CHECK(testapp_receive(receiver_args(Q_A, 1), &r));
    check_clean(r, 1, 1);
    CHECK(r.firstUs > 0 && r.firstUs == r.lastUs);

    // Najmanja i najveca dozvoljena velicina.
    CHECK(testapp_send(sender_args(Q_B, 1, 0, false, 200), &s) && s.codes[R_OK] == 1);
    CHECK(testapp_send(sender_args(Q_B, 1, 1, false, 201), &s) && s.codes[R_OK] == 1);
    CHECK(testapp_send(sender_args(Q_B, 1, MAX_MESSAGE_SIZE, false, 202), &s) && s.codes[R_OK] == 1);
    CHECK(testapp_receive(receiver_args(Q_B, 3), &r));
    check_clean(r, 3, 3);

    // messageId van opsega koji primalac prati.
    CHECK(testapp_send(sender_args(Q_B, 2, 16, false, 1 << 20), &s) && s.codes[R_OK] == 2);
    CHECK(testapp_receive(receiver_args(Q_B, 2), &r));
    CHECK(r.subscribeCode == R_OK && r.received == 2 && r.outOfRange == 2 && r.distinct == 0 && r.duplicates == 0);
    CHECK(r.corrupted == 0);

    // Posiljalac koji ne prima obavestenja ne ceka na njih.
    DWORD t0 = GetTickCount();
    SenderArgs quick = sender_args(Q_A, 20, 16, false, 1);
    quick.waitMs = 20000;
    CHECK(testapp_send(quick, &s));
    CHECK(GetTickCount() - t0 < 5000);

    env_stop();
}

static void test_sender_errors()
{
    CHECK(env_start());
    SenderReport s = {};

    CHECK(testapp_send(sender_args(Q_NONE, 3, 16, false, 1), &s));
    CHECK(s.sent == 3 && s.codes[R_UNKNOWN_QUEUE] == 3 && s.codes[R_OK] == 0);

    // Obavestenje se ocekuje samo za poruke koje je servis prihvatio.
    SenderArgs refused = sender_args(Q_NONE, 3, 16, true, 1);
    refused.waitMs = 200;
    CHECK(testapp_send(refused, &s));
    CHECK(s.codes[R_UNKNOWN_QUEUE] == 3 && s.expectedNotify == 0 && s.delivered == 0 && s.unexpectedNotify == 0);

    CHECK(testapp_send(sender_args(Q_A, 2, MAX_MESSAGE_SIZE + 1, false, 1), &s));
    CHECK(s.sent == 2 && s.codes[R_TOO_BIG] == 2 && s.codes[R_OK] == 0);
    CHECK(pending_count(Q_A) == 0);

    // Poruka sa potvrdom je duplikat dok prva jos ceka na isporuku.
    SenderArgs dup = sender_args(Q_B, 3, 32, true, 1);
    dup.repeatCount = 3;
    dup.waitMs = 200;
    CHECK(testapp_send(dup, &s));
    CHECK(s.sent == 6 && s.codes[R_OK] == 3 && s.codes[R_DUPLICATE] == 3);
    CHECK(s.expectedNotify == 3 && s.delivered == 0 && s.unexpectedNotify == 0);
    CHECK(pending_count(Q_B) == 3);

    // Bez potvrde nema duplikata.
    SenderArgs again = sender_args(Q_A, 3, 32, false, 1);
    again.repeatCount = 3;
    CHECK(testapp_send(again, &s));
    CHECK(s.sent == 6 && s.codes[R_OK] == 6 && s.codes[R_DUPLICATE] == 0);

    // Isti messageId od dva procesa nije duplikat.
    CHECK(testapp_send(sender_args(Q_B, 10, 32, true, 100), &s) && s.codes[R_OK] == 10);
    CHECK(testapp_send(sender_args(Q_B, 10, 32, true, 100), &s) && s.codes[R_OK] == 10 && s.codes[R_DUPLICATE] == 0);
    ReceiverReport r = {};
    CHECK(testapp_receive(receiver_args(Q_B, 23), &r));
    check_clean(r, 23, 13, 1);                       // 1..3, pa 100..109 dva puta: jedan pad messageId

    // Servis javlja da poruka nije isporucena.
    SenderArgs lost = sender_args(Q_A, 4, 32, true, UNDELIVERABLE_ID);
    CHECK(testapp_send(lost, &s));
    CHECK(s.codes[R_OK] == 4 && s.expectedNotify == 4 && s.delivered == 0 && s.failed == 4 && s.unexpectedNotify == 0);

    // Red je pun.
    CHECK(testapp_send(sender_args(Q_SMALL, 8, 32, false, 1), &s));
    CHECK(s.codes[R_OK] == SMALL_LIMIT && s.codes[R_NO_BUFFER] == 8 - SMALL_LIMIT);

    // Pool je pun i niko ne cita: poruka se ponavlja do isteka cekanja, pa ostaje R_NO_BUFFER.
    SenderArgs press = sender_args(Q_SMALL, 2, 32, false, 100);
    press.retryMs = 1;
    press.waitMs = 150;
    CHECK(testapp_send(press, &s));
    CHECK(s.sent == 2 && s.codes[R_NO_BUFFER] == 2 && s.codes[R_OK] == 0 && s.retries > 2);
    CHECK(s.retries <= 2 * 160);                     // izmedju pokusaja se ceka retryMs
    CHECK(s.elapsedMs >= 250);

    // Obavestenje za poruku koja nije poslata se broji kao neocekivano.
    SenderArgs stray = sender_args(Q_A, 1, 16, true, STRAY_NOTIFY_ID);
    stray.waitMs = 200;
    CHECK(testapp_send(stray, &s));
    CHECK(s.codes[R_OK] == 1 && s.expectedNotify == 1 && s.delivered == 0 && s.unexpectedNotify == 1);

    // Neispravni argumenti i nedostupan servis.
    SenderArgs bad = sender_args(Q_A, 0, 16, false, 1);
    CHECK(!testapp_send(bad, &s));
    bad = sender_args(Q_A, 5, -1, false, 1);
    CHECK(!testapp_send(bad, &s));
    bad = sender_args(Q_A, 5, 16, false, 1);
    bad.port = closed_port();
    CHECK(!testapp_send(bad, &s) && !s.connected);

    env_stop();
}

static void test_receiver_errors()
{
    CHECK(env_start());
    ReceiverReport r = {};

    DWORD t0 = GetTickCount();
    CHECK(testapp_receive(receiver_args(Q_NONE, 0), &r));
    CHECK(r.connected && r.subscribeCode == R_UNKNOWN_QUEUE && r.received == 0);
    CHECK(GetTickCount() - t0 < 3000);               // bez uspesne pretplate nema cekanja

    // Bez poruka ceka se do isteka ukupnog vremena.
    ReceiverArgs idle = receiver_args(Q_A, 0);
    idle.totalMs = 400;
    t0 = GetTickCount();
    CHECK(testapp_receive(idle, &r));
    CHECK(r.subscribeCode == R_OK && r.received == 0);
    CHECK(GetTickCount() - t0 >= 300);

    ReceiverArgs none = receiver_args(Q_A, 1);
    none.port = closed_port();
    CHECK(!testapp_receive(none, &r) && !r.connected);

    env_stop();
}

struct DeadSeen {
    int count;
    int firstId;
    int lastId;
    long sizes;
};

static void on_dead_item(int messageId, int size, void* ctx)
{
    DeadSeen* s = (DeadSeen*)ctx;
    if (s->count == 0)
        s->firstId = messageId;
    s->lastId = messageId;
    s->sizes += size;
    ++s->count;
}

static void test_dead_and_resend()
{
    CHECK(env_start());

    int sizes[] = { 0, 10, 500, 1024, 77 };
    for (int i = 0; i < 5; ++i)
        CHECK(add_dead(Q_A, 100 + i, sizes[i]));

    DeadReport d = {};
    DeadSeen seen = {};
    CHECK(testapp_dead(tk_local_port(), Q_A, on_dead_item, &seen, &d));
    CHECK(d.connected && d.code == R_OK && d.count == 5 && d.corrupted == 0);
    CHECK(seen.count == 5 && seen.firstId == 100 && seen.lastId == 104 && seen.sizes == 0 + 10 + 500 + 1024 + 77);

    seen = {};
    CHECK(testapp_dead(tk_local_port(), Q_B, on_dead_item, &seen, &d));
    CHECK(d.code == R_OK && d.count == 0 && seen.count == 0);

    CHECK(add_dead(Q_SMALL, 300, 40) && add_dead(Q_SMALL, 301, 40, true));
    CHECK(testapp_dead(tk_local_port(), Q_SMALL, NULL, NULL, &d));
    CHECK(d.code == R_OK && d.count == 2 && d.corrupted == 1);

    CHECK(testapp_dead(tk_local_port(), Q_NONE, NULL, NULL, &d));
    CHECK(d.connected && d.code == R_UNKNOWN_QUEUE && d.count == 0);

    // Spisak koji se salje u vise delova.
    for (int i = 0; i < 250; ++i)
        CHECK(add_dead(Q_B, 1000 + i, (i * 13) % (MAX_MESSAGE_SIZE + 1)));
    seen = {};
    CHECK(testapp_dead(tk_local_port(), Q_B, on_dead_item, &seen, &d));
    CHECK(d.code == R_OK && d.count == 250 && d.corrupted == 0);
    CHECK(seen.count == 250 && seen.firstId == 1000 && seen.lastId == 1249);

    // Resend vraca poruku u red, pa je primalac dobija.
    int code = -100;
    CHECK(testapp_resend(tk_local_port(), Q_A, 102, &code) && code == R_OK);
    CHECK(testapp_resend(tk_local_port(), Q_A, 102, &code) && code == R_NOT_FOUND);
    CHECK(testapp_resend(tk_local_port(), Q_NONE, 102, &code) && code == R_UNKNOWN_QUEUE);
    CHECK(testapp_dead(tk_local_port(), Q_A, NULL, NULL, &d) && d.count == 4);

    ReceiverReport r = {};
    CHECK(testapp_receive(receiver_args(Q_A, 1), &r));
    check_clean(r, 1, 1);

    CHECK(!testapp_resend(closed_port(), Q_A, 1, &code));
    CHECK(!testapp_dead(closed_port(), Q_A, NULL, NULL, &d) && !d.connected);

    env_stop();
}

static void test_command_line()
{
    CHECK(env_start());
    char out[2048] = {};
    char args[256] = {};
    int port = tk_local_port();

    char path[512] = {};
    CHECK(exe_path(path, sizeof(path)));
    FILE* f = fopen(path, "rb");
    CHECK(f != NULL);                                // TestApp.exe mora da bude izgradjen pored UnitTests.exe
    if (f == NULL) {
        env_stop();
        return;
    }
    fclose(f);

    CHECK(run_child("", out, sizeof(out)) == 1 && has(out, "Upotreba"));
    CHECK(run_child("nesto", out, sizeof(out)) == 1);
    CHECK(run_child("sender 1 2 3", out, sizeof(out)) == 1);

    const char* bad[] = {
        "sender 0 1 10 16 0",                 // port
        "sender 70000 1 10 16 0",
        "sender %d 1 0 16 0",                 // broj poruka
        "sender %d 1 10 1000001 0",           // velicina
        "sender %d 1 10 16 2",                // needAck
        "sender %d 1 10 16 0 7 8",            // dva prva messageId
        "sender %d 1 10 16 0 cekanje=x",
        "sender %d 1 10 16 0 ponovo=11",      // vise od broja poruka
        "sender %d 1 10 16 0 pritisak=x",
        "sender %d 1 10 16 0 pritisak=60001",
        "sender %d 1 10 16 0 2147483647",     // messageId prelazi opseg
        "receiver %d",
        "receiver %d 1 nesto",
        "receiver %d 1 ocekivano=-1",
        "receiver %d 1 mirovanje=0",
        "dead %d",
        "dead %d 1 2",
        "resend %d 1",
    };
    for (const char* tmpl : bad) {
        snprintf(args, sizeof(args), tmpl, port);
        CHECK(run_child(args, out, sizeof(out)) == 1);
    }

    // Servis nije dostupan.
    int dead = closed_port();
    snprintf(args, sizeof(args), "sender %d 1 5 16 0", dead);
    CHECK(run_child(args, out, sizeof(out)) == 2 && has(out, "Greska"));
    snprintf(args, sizeof(args), "receiver %d 1", dead);
    CHECK(run_child(args, out, sizeof(out)) == 2);
    snprintf(args, sizeof(args), "dead %d 1", dead);
    CHECK(run_child(args, out, sizeof(out)) == 2);
    snprintf(args, sizeof(args), "resend %d 1 1", dead);
    CHECK(run_child(args, out, sizeof(out)) == 2);

    // Servis odbija zahtev.
    snprintf(args, sizeof(args), "receiver %d %d", port, Q_NONE);
    CHECK(run_child(args, out, sizeof(out)) == 3 && has(out, "pretplata=unknown_queue") && !has(out, "spreman"));
    snprintf(args, sizeof(args), "dead %d %d", port, Q_NONE);
    CHECK(run_child(args, out, sizeof(out)) == 3 && has(out, "DEAD red=9 kod=unknown_queue broj=0"));
    snprintf(args, sizeof(args), "resend %d %d 5", port, Q_A);
    CHECK(run_child(args, out, sizeof(out)) == 3 && has(out, "RESEND red=1 poruka=5 kod=not_found"));

    env_stop();
}

static void test_two_processes()
{
    CHECK(env_start());
    char out[2048] = {};
    char args[256] = {};
    int port = tk_local_port();

    // Posiljalac i primalac su oba poseban proces.
    snprintf(args, sizeof(args), "receiver %d %d ocekivano=50 ukupno=30", port, Q_A);
    FILE* rcv = start_child(args);
    CHECK(rcv != NULL);
    snprintf(args, sizeof(args), "sender %d %d 50 64 0 1000", port, Q_A);
    CHECK(run_child(args, out, sizeof(out)) == 0);
    CHECK(has(out, "SENDER poslato=50 ok=50 unknown_queue=0"));
    CHECK(has(out, "delivered=0 failed=0 neocekivano=0 notify_min_ms=-1"));
    CHECK(has(out, "MERENJE prvo_slanje_us=") && field(out, "ponovljeno=") == 0 && field(out, "poslednje_obavestenje_us=") == 0);
    long long sentFirst = field(out, "prvo_slanje_us=");
    long long sentLast = field(out, "poslednje_slanje_us=");
    CHECK(sentFirst > 0 && sentLast >= sentFirst);
    if (rcv != NULL) {
        CHECK(finish_child(rcv, out, sizeof(out)) == 0);
        CHECK(has(out, "RECEIVER pretplata=ok primljeno=50 razlicitih=50 duplikata=0 neuredno=0 ostecenih=0 van_opsega=0"));
        CHECK(has(out, "RECEIVER spreman") && strstr(out, "RECEIVER spreman") < strstr(out, "RECEIVER pretplata=ok"));
        long long first = field(out, "MERENJE prvo_us=");
        long long last = field(out, "poslednje_us=");
        CHECK(first >= sentFirst && last >= first);        // isti sat u oba procesa
    }

    // Posiljalac iz ovog procesa, primalac poseban proces koji kasni sa povratkom iz poziva.
    snprintf(args, sizeof(args), "receiver %d %d ocekivano=20 kasni=60 ukupno=30", port, Q_B);
    rcv = start_child(args);
    CHECK(rcv != NULL);
    CHECK(wait_subscriber(Q_B, true, 10000));
    SenderReport s = {};
    SenderArgs a = sender_args(Q_B, 20, 100, true, 1);
    a.waitMs = 15000;
    CHECK(testapp_send(a, &s));
    CHECK(s.codes[R_OK] == 20 && s.expectedNotify == 20);
    CHECK(s.delivered == 20 && s.failed == 0 && s.unexpectedNotify == 0);
    CHECK(s.minNotifyMs >= 40 && s.minNotifyMs < 1000);          // prvo obavestenje stize posle povratka iz prvog poziva
    CHECK(s.firstSendUs > 0 && s.lastNotifyUs >= s.firstSendUs);
    if (rcv != NULL) {
        CHECK(finish_child(rcv, out, sizeof(out)) == 0);
        CHECK(has(out, "primljeno=20 razlicitih=20 duplikata=0 neuredno=0 ostecenih=0"));
        long long first = field(out, "MERENJE prvo_us=");
        long long last = field(out, "poslednje_us=");
        CHECK(first >= s.firstSendUs && last >= first);
        CHECK(s.lastNotifyUs >= last);                     // DELIVERED stize posle povratka iz poslednjeg poziva
    }

    // Druga pretplata na isti red.
    snprintf(args, sizeof(args), "receiver %d %d ukupno=2", port, Q_A);
    rcv = start_child(args);
    CHECK(rcv != NULL);
    CHECK(wait_subscriber(Q_A, true, 10000));
    ReceiverReport r = {};
    CHECK(testapp_receive(receiver_args(Q_A, 0), &r));
    CHECK(r.connected && r.subscribeCode == R_ALREADY_SUBSCRIBED && r.received == 0);
    if (rcv != NULL) {
        CHECK(finish_child(rcv, out, sizeof(out)) == 0);
        CHECK(has(out, "pretplata=ok primljeno=0"));
    }
    CHECK(wait_subscriber(Q_A, false, 5000));

    // Primalac koji ne cita: povratni poziv se ne vraca, pa posiljalac ne dobija obavestenja.
    snprintf(args, sizeof(args), "receiver %d %d blok ukupno=2", port, Q_A);
    rcv = start_child(args);
    CHECK(rcv != NULL);
    CHECK(wait_subscriber(Q_A, true, 10000));
    SenderArgs b = sender_args(Q_A, 3, 32, true, 1);
    b.waitMs = 500;
    CHECK(testapp_send(b, &s));
    CHECK(s.codes[R_OK] == 3 && s.expectedNotify == 3 && s.delivered == 0 && s.failed == 0);
    if (rcv != NULL) {
        CHECK(finish_child(rcv, out, sizeof(out)) == 0);
        CHECK(has(out, "RECEIVER blokiran poruka=1"));
        CHECK(has(out, "RECEIVER pretplata=ok primljeno=1 "));
    }
    CHECK(wait_subscriber(Q_A, false, 5000));        // proces je zavrsen, pretplata je skinuta
    CHECK(pending_count(Q_A) == 3);                  // nijedna poruka nije potvrdjena

    env_stop();
}

static void test_backpressure()
{
    CHECK(env_start());
    char out[2048] = {};
    char args[256] = {};
    int port = tk_local_port();

    // Primalac kasni, red od SMALL_LIMIT mesta se puni: posiljalac ponavlja dok se ne oslobodi mesto.
    snprintf(args, sizeof(args), "receiver %d %d ocekivano=40 kasni=15 ukupno=60", port, Q_SMALL);
    FILE* rcv = start_child(args);
    CHECK(rcv != NULL);
    CHECK(wait_subscriber(Q_SMALL, true, 10000));
    SenderReport s = {};
    SenderArgs a = sender_args(Q_SMALL, 40, 32, false, 1);
    a.retryMs = 1;
    a.waitMs = 20000;
    CHECK(testapp_send(a, &s));
    CHECK(s.sent == 40 && s.codes[R_OK] == 40 && s.codes[R_NO_BUFFER] == 0 && s.retries > 0);
    if (rcv != NULL) {
        CHECK(finish_child(rcv, out, sizeof(out)) == 0);
        CHECK(has(out, "RECEIVER pretplata=ok primljeno=40 razlicitih=40 duplikata=0 neuredno=0 ostecenih=0"));
    }
    CHECK(wait_subscriber(Q_SMALL, false, 5000));

    // Isto kao poseban proces, sa komandne linije.
    snprintf(args, sizeof(args), "receiver %d %d ocekivano=25 kasni=15 ukupno=60", port, Q_SMALL);
    rcv = start_child(args);
    CHECK(rcv != NULL);
    CHECK(wait_subscriber(Q_SMALL, true, 10000));
    snprintf(args, sizeof(args), "sender %d %d 25 32 0 1 pritisak=1 cekanje=20000", port, Q_SMALL);
    CHECK(run_child(args, out, sizeof(out)) == 0);
    CHECK(has(out, "SENDER poslato=25 ok=25 unknown_queue=0 too_big=0 duplicate=0 no_buffer=0"));
    CHECK(field(out, "ponovljeno=") > 0);
    if (rcv != NULL) {
        CHECK(finish_child(rcv, out, sizeof(out)) == 0);
        CHECK(has(out, "primljeno=25 razlicitih=25"));
    }

    env_stop();
}

void test_testapp()
{
    test_payload_and_format();
    test_sender_receiver();
    test_sender_errors();
    test_receiver_errors();
    test_dead_and_resend();
    test_command_line();
    test_two_processes();
    test_backpressure();
}