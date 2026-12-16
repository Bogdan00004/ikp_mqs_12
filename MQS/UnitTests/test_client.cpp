// test_client.cpp - testovi za biblioteku MqsClient. Servis glumi nit koja slusa na
// loopback adresi i na zahteve odgovara prema broju reda (vidi Q_* konstante).
#include <stdlib.h>
#include <string.h>
#include "common.h"
#include <tlhelp32.h>
#include "net.h"
#include "protocol.h"
#include "mqs_client.h"
#include "test_util.h"

// Redovi sa posebnim ponasanjem lazne strane servisa.
constexpr int Q_OK = 7;            // sve uspeva
constexpr int Q_UNKNOWN = 8;       // SUBSCRIBE, SEND i GET_DEAD vracaju R_UNKNOWN_QUEUE
constexpr int Q_TAKEN = 9;         // SUBSCRIBE vraca R_ALREADY_SUBSCRIBED
constexpr int Q_PUSH = 4;          // pre odgovora na SUBSCRIBE stize jedna poruka
constexpr int Q_DEAD = 5;          // GET_DEAD vraca DEAD_TOTAL poruka u delovima
constexpr int Q_EMPTY = 6;         // GET_DEAD vraca jedan prazan, poslednji deo
constexpr int Q_HANG = 96;         // SEND ostaje bez odgovora
constexpr int Q_GARBAGE = 97;      // SEND se odbija okvirom nepoznatog tipa
constexpr int Q_LATE = 98;         // SEND dobija odgovor tek posle LATE_MS (paran messageId R_OK, neparan R_UNKNOWN_QUEUE)
constexpr int Q_DROP = 99;         // SEND prekida vezu
constexpr int LATE_MS = 600;
constexpr int DEAD_TOTAL = 250;
constexpr int DEAD_FIRST_ID = 1000;
constexpr int MSG_NOT_FOUND = 404; // Resend za ovaj messageId vraca R_NOT_FOUND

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

static int dead_size(int i)
{
    return (i * 13) % (MAX_MESSAGE_SIZE + 1);
}

//  stanje povratnih poziva

static volatile LONG g_entered;          // koliko puta je poziv ulazio u on_message
static volatile LONG g_exited;           // koliko puta se on_message vratio
static volatile LONG g_badPayloads;
static int  g_gotQueue, g_gotMsg, g_gotSize;
static int  g_cbDelayMs;
static HANDLE g_cbBlock;                 // ako nije NULL, on_message ceka na njega

static volatile LONG g_notifyCalls;
static int g_notifyQueue, g_notifyMsg, g_notifyStatus;

static void reset_callback_state()
{
    g_entered = 0;
    g_exited = 0;
    g_badPayloads = 0;
    g_gotQueue = g_gotMsg = g_gotSize = 0;
    g_cbDelayMs = 0;
    g_cbBlock = NULL;
    g_notifyCalls = 0;
    g_notifyQueue = g_notifyMsg = g_notifyStatus = 0;
}

static void on_message(int queueId, int messageId, const void* data, int size)
{
    InterlockedIncrement(&g_entered);
    g_gotQueue = queueId;
    g_gotMsg = messageId;
    g_gotSize = size;
    if (!payload_ok((const char*)data, messageId, size))
        InterlockedIncrement(&g_badPayloads);
    if (g_cbBlock != NULL)
        WaitForSingleObject(g_cbBlock, INFINITE);
    if (g_cbDelayMs > 0)
        Sleep(g_cbDelayMs);
    InterlockedIncrement(&g_exited);
}

static void on_notify(int queueId, int messageId, int status)
{
    g_notifyQueue = queueId;
    g_notifyMsg = messageId;
    g_notifyStatus = status;
    InterlockedIncrement(&g_notifyCalls);
}

static bool wait_for(volatile LONG* v, LONG target, int ms)
{
    DWORD t0 = GetTickCount();
    while (*v < target) {
        if (GetTickCount() - t0 > (DWORD)ms)
            return false;
        Sleep(2);
    }
    return true;
}

//  lazni servis

constexpr int MAX_CONFIRMS = 256;

struct Fake {
    SOCKET listener;
    SOCKET conn;
    int    port;
    bool   started;                          // fake_start je uspeo, pa sendCs postoji
    HANDLE thread;
    CRITICAL_SECTION sendCs;                 // pisu i nit servisa i test
    volatile LONG sends;                     // primljeni SEND okviri
    volatile LONG sendErrors;                // SEND sa pogresnim sadrzajem
    volatile LONG ackSends;                  // SEND okviri sa needAck
    volatile LONG subscribes;
    volatile LONG confirmCount;
    int confQueue[MAX_CONFIRMS];
    int confMsg[MAX_CONFIRMS];
    int confExited[MAX_CONFIRMS];            // koliko se povratnih poziva vratilo kad je stigla potvrda
};

static bool fake_result(Fake* f, int reqType, int queueId, int messageId, int code)
{
    EnterCriticalSection(&f->sendCs);
    bool ok = proto_send_result(f->conn, reqType, queueId, messageId, code);
    LeaveCriticalSection(&f->sendCs);
    return ok;
}

static bool fake_deliver(Fake* f, int queueId, int messageId, int size)
{
    char buf[MAX_MESSAGE_SIZE];
    fill_payload(buf, messageId, size);
    EnterCriticalSection(&f->sendCs);
    bool ok = proto_send_deliver(f->conn, queueId, messageId, buf, size);
    LeaveCriticalSection(&f->sendCs);
    return ok;
}

static bool fake_notify(Fake* f, int queueId, int messageId, int status)
{
    EnterCriticalSection(&f->sendCs);
    bool ok = proto_send_notify(f->conn, queueId, messageId, status);
    LeaveCriticalSection(&f->sendCs);
    return ok;
}

static bool fake_send_dead(Fake* f, int queueId)
{
    MsgBlock* blocks = (MsgBlock*)malloc(sizeof(MsgBlock) * DEAD_PART_SIZE);
    DeadItem items[DEAD_PART_SIZE] = {};
    bool ok = blocks != NULL;
    for (int start = 0; ok && start < DEAD_TOTAL; start += DEAD_PART_SIZE) {
        int n = DEAD_TOTAL - start < DEAD_PART_SIZE ? DEAD_TOTAL - start : DEAD_PART_SIZE;
        for (int i = 0; i < n; ++i) {
            int id = DEAD_FIRST_ID + start + i;
            blocks[i].refs = 1;
            blocks[i].size = dead_size(start + i);
            fill_payload(blocks[i].data, id, blocks[i].size);
            items[i].messageId = id;
            items[i].block = &blocks[i];
        }
        EnterCriticalSection(&f->sendCs);
        ok = proto_send_dead_part(f->conn, queueId, items, n, start + n >= DEAD_TOTAL);
        LeaveCriticalSection(&f->sendCs);
    }
    free(blocks);
    return ok;
}

// Obradjuje jedan okvir koji je poslala biblioteka; false = prekini vezu.
static bool fake_handle(Fake* f, const FrameHeader& h)
{
    SOCKET s = f->conn;
    switch (h.type) {
    case F_SUBSCRIBE: {
        int q = 0;
        if (!proto_read_subscribe(s, h.length, &q))
            return false;
        InterlockedIncrement(&f->subscribes);
        int code = R_OK;
        if (q == Q_UNKNOWN)
            code = R_UNKNOWN_QUEUE;
        else if (q == Q_TAKEN)
            code = R_ALREADY_SUBSCRIBED;
        if (q == Q_PUSH && !fake_deliver(f, Q_PUSH, 77, 33))     // radnik moze da preteke odgovor
            return false;
        return fake_result(f, REQ_SUBSCRIBE, q, 0, code);
    }
    case F_SEND: {
        BodySend b = {};
        char buf[MAX_MESSAGE_SIZE];
        if (h.length < sizeof(b) || !net_recv_all(s, &b, sizeof(b)))
            return false;
        unpack_send(&b);
        if (b.size > (uint32_t)MAX_MESSAGE_SIZE || h.length != sizeof(b) + b.size)
            return false;
        if (b.size > 0 && !net_recv_all(s, buf, (int)b.size))
            return false;
        int q = (int)b.queueId, m = (int)b.messageId;
        InterlockedIncrement(&f->sends);
        if (b.needAck)
            InterlockedIncrement(&f->ackSends);

        switch (q) {
        case Q_OK:
            if (!payload_ok(buf, m, (int)b.size))
                InterlockedIncrement(&f->sendErrors);
            return fake_result(f, REQ_SEND, q, m, R_OK);
        case Q_UNKNOWN:
            return fake_result(f, REQ_SEND, q, m, R_UNKNOWN_QUEUE);
        case Q_HANG:
            return true;
        case Q_GARBAGE: {
            FrameHeader bad = {};
            bad.type = htonl(999);
            bad.length = 0;
            EnterCriticalSection(&f->sendCs);
            bool ok = net_send_all(s, &bad, sizeof(bad));
            LeaveCriticalSection(&f->sendCs);
            return ok;
        }
        case Q_LATE:
            Sleep(LATE_MS);
            return fake_result(f, REQ_SEND, q, m, m % 2 == 0 ? R_OK : R_UNKNOWN_QUEUE);
        case Q_DROP:
            shutdown(s, SD_BOTH);
            return false;
        default:
            return fake_result(f, REQ_SEND, q, m, R_OK);
        }
    }
    case F_GET_DEAD: {
        int q = 0;
        if (!proto_read_get_dead(s, h.length, &q))
            return false;
        if (q == Q_DEAD)
            return fake_send_dead(f, q);
        if (q == Q_EMPTY) {
            EnterCriticalSection(&f->sendCs);
            bool ok = proto_send_dead_part(s, q, NULL, 0, true);
            LeaveCriticalSection(&f->sendCs);
            return ok;
        }
        return fake_result(f, REQ_GET_DEAD, q, 0, R_UNKNOWN_QUEUE);
    }
    case F_RESEND: {
        int q = 0, m = 0;
        if (!proto_read_resend(s, h.length, &q, &m))
            return false;
        return fake_result(f, REQ_RESEND, q, m, (m == MSG_NOT_FOUND || q == Q_LATE) ? R_NOT_FOUND : R_OK);
    }
    case F_CONFIRM: {
        int q = 0, m = 0;
        if (!proto_read_confirm(s, h.length, &q, &m))
            return false;
        LONG i = f->confirmCount;
        if (i < MAX_CONFIRMS) {
            f->confQueue[i] = q;
            f->confMsg[i] = m;
            f->confExited[i] = (int)g_exited;
        }
        InterlockedIncrement(&f->confirmCount);
        return true;
    }
    default:
        return false;
    }
}

static DWORD WINAPI fake_thread(LPVOID p)
{
    Fake* f = (Fake*)p;
    FrameHeader h = {};
    while (frame_read_header(f->conn, &h)) {
        if (!fake_handle(f, h))
            break;
    }
    return 0;
}

static bool fake_start(Fake* f)
{
    memset(f, 0, sizeof(*f));
    f->conn = INVALID_SOCKET;
    f->listener = net_listen("127.0.0.1", 0, 1);
    if (f->listener == INVALID_SOCKET)
        return false;
    f->port = net_local_port(f->listener);
    if (f->port <= 0) {
        closesocket(f->listener);
        return false;
    }
    InitializeCriticalSection(&f->sendCs);
    f->started = true;
    return true;
}

// Poziva se posle MqsConnect: veza je vec u redu cekanja listening soketa.
static bool fake_accept(Fake* f)
{
    f->conn = accept(f->listener, NULL, NULL);
    if (f->conn == INVALID_SOCKET)
        return false;
    f->thread = CreateThread(NULL, 0, fake_thread, f, 0, NULL);
    return f->thread != NULL;
}

static void fake_stop(Fake* f)
{
    if (!f->started)
        return;
    if (f->conn != INVALID_SOCKET)
        shutdown(f->conn, SD_BOTH);
    if (f->thread != NULL) {
        WaitForSingleObject(f->thread, INFINITE);
        CloseHandle(f->thread);
    }
    if (f->conn != INVALID_SOCKET)
        closesocket(f->conn);
    closesocket(f->listener);
    DeleteCriticalSection(&f->sendCs);
    f->started = false;
}

static bool open_session(Fake* f)
{
    if (!fake_start(f))
        return false;
    if (!MqsConnect("127.0.0.1", f->port)) {
        fake_stop(f);
        return false;
    }
    return fake_accept(f);
}

static void close_session(Fake* f)
{
    MqsDisconnect();
    fake_stop(f);
}

static int thread_count()
{
    DWORD pid = GetCurrentProcessId();
    int n = 0;
    HANDLE snap = CreateToolhelp32Snapshot(TH32CS_SNAPTHREAD, 0);
    if (snap == INVALID_HANDLE_VALUE)
        return -1;
    THREADENTRY32 te = {};
    te.dwSize = sizeof(te);
    if (Thread32First(snap, &te)) {
        do {
            if (te.th32OwnerProcessID == pid)
                ++n;
        } while (Thread32Next(snap, &te));
    }
    CloseHandle(snap);
    return n;
}

//  zahtevi i odgovori

static void test_client_requests()
{
    reset_callback_state();

    // Pre povezivanja nijedan poziv ne sme da visi.
    MqsDeadLetter* none = NULL;
    int noneCount = 0;
    CHECK(SendMessage(Q_OK, 1, NULL, 0, false) == MQS_ERR_CONNECTION);
    CHECK(MqsSubscribe(Q_OK, on_message) == MQS_ERR_CONNECTION);
    CHECK(Resend(Q_OK, 1) == MQS_ERR_CONNECTION);
    CHECK(GetDeadLetters(Q_OK, &none, &noneCount) == MQS_ERR_CONNECTION);
    MqsDisconnect();                                    // bez veze ne radi nista

    // Prvi ciklus zagreva sistem (pomocne niti WinSock-a), pa se broje niti.
    {
        Fake warm = {};
        CHECK(open_session(&warm));
        close_session(&warm);
    }
    Fake f = {};
    CHECK(fake_start(&f));
    int threadsBefore = thread_count();
    CHECK(MqsConnect("127.0.0.1", f.port));
    CHECK(fake_accept(&f));
    CHECK(!MqsConnect("127.0.0.1", f.port));            // vec povezan

    CHECK(MqsSubscribe(Q_OK, on_message) == R_OK);
    CHECK(MqsSubscribe(Q_UNKNOWN, on_message) == R_UNKNOWN_QUEUE);
    CHECK(MqsSubscribe(Q_TAKEN, on_message) == R_ALREADY_SUBSCRIBED);
    CHECK(MqsSubscribe(Q_OK, NULL) == MQS_ERR_ARGUMENT);
    CHECK(f.subscribes == 3);

    char buf[MAX_MESSAGE_SIZE + 1];
    fill_payload(buf, 5, MAX_MESSAGE_SIZE);
    CHECK(SendMessage(Q_OK, 5, buf, MAX_MESSAGE_SIZE, true) == R_OK);
    CHECK(SendMessage(Q_OK, 5, buf, 0, false) == R_OK);
    CHECK(SendMessage(Q_OK, 6, NULL, 0, false) == R_OK);
    CHECK(SendMessage(Q_UNKNOWN, 5, buf, 10, false) == R_UNKNOWN_QUEUE);
    LONG sendsBefore = f.sends;
    CHECK(SendMessage(Q_OK, 5, buf, MAX_MESSAGE_SIZE + 1, false) == R_TOO_BIG);
    CHECK(SendMessage(Q_OK, 5, buf, -1, false) == MQS_ERR_ARGUMENT);
    CHECK(SendMessage(Q_OK, 5, NULL, 4, false) == MQS_ERR_ARGUMENT);
    CHECK(f.sends == sendsBefore);                      // nista od toga nije poslato
    CHECK(f.sendErrors == 0);
    CHECK(f.ackSends == 1);

    CHECK(Resend(Q_OK, 12) == R_OK);
    CHECK(Resend(Q_OK, MSG_NOT_FOUND) == R_NOT_FOUND);

    // GetDeadLetters: 250 poruka stize u tri dela i sastavlja se u jednu listu.
    MqsDeadLetter* list = NULL;
    int count = -1;
    CHECK(GetDeadLetters(Q_DEAD, &list, &count) == R_OK);
    CHECK(count == DEAD_TOTAL && list != NULL);
    bool allGood = count == DEAD_TOTAL;
    for (int i = 0; allGood && i < count; ++i) {
        allGood = list[i].messageId == DEAD_FIRST_ID + i && list[i].size == dead_size(i) &&
            payload_ok((const char*)list[i].data, list[i].messageId, list[i].size);
    }
    CHECK(allGood);
    MqsFreeDeadLetters(list, count);

    CHECK(GetDeadLetters(Q_EMPTY, &list, &count) == R_OK);
    CHECK(count == 0 && list == NULL);
    CHECK(GetDeadLetters(Q_UNKNOWN, &list, &count) == R_UNKNOWN_QUEUE);
    CHECK(count == 0 && list == NULL);
    CHECK(GetDeadLetters(Q_DEAD, NULL, &count) == MQS_ERR_ARGUMENT);
    MqsFreeDeadLetters(NULL, 0);

    // Odjava: brza, bez niti koje ostaju, a posle nje pozivi vracaju gresku.
    DWORD t0 = GetTickCount();
    MqsDisconnect();
    CHECK(GetTickCount() - t0 < 1000);
    CHECK(SendMessage(Q_OK, 1, NULL, 0, false) == MQS_ERR_CONNECTION);
    fake_stop(&f);
    int threadsAfter = thread_count();
    for (int i = 0; i < 100 && threadsAfter > threadsBefore; ++i) {
        Sleep(10);
        threadsAfter = thread_count();
    }
    CHECK(threadsBefore > 0 && threadsAfter <= threadsBefore);

    // Posle odjave moze ponovo da se poveze.
    Fake g = {};
    CHECK(open_session(&g));
    CHECK(SendMessage(Q_OK, 9, NULL, 0, false) == R_OK);
    close_session(&g);

    // Nema nikoga na portu.
    CHECK(!MqsConnect("127.0.0.1", f.port));
}

static void test_client_sequential()
{
    reset_callback_state();
    Fake f = {};
    CHECK(open_session(&f));

    int bad = 0;
    for (int i = 1; i <= 1000; ++i) {
        char buf[MAX_MESSAGE_SIZE];
        int size = (i * 37) % (MAX_MESSAGE_SIZE + 1);
        fill_payload(buf, i, size);
        if (SendMessage(Q_OK, i, buf, size, i % 2 == 0) != R_OK)
            ++bad;
    }
    CHECK(bad == 0);
    CHECK(f.sends == 1000);
    CHECK(f.sendErrors == 0);
    CHECK(f.ackSends == 500);
    close_session(&f);
}

//  poruke i obavestenja

static void test_client_deliver()
{
    reset_callback_state();
    Fake f = {};
    CHECK(open_session(&f));
    CHECK(MqsSubscribe(Q_OK, on_message) == R_OK);

    // Potvrda ne sme da stigne dok se povratni poziv nije vratio.
    g_cbDelayMs = 150;
    CHECK(fake_deliver(&f, Q_OK, 42, 300));
    CHECK(wait_for(&f.confirmCount, 1, 3000));
    CHECK(g_entered == 1 && g_exited == 1);
    CHECK(g_gotQueue == Q_OK && g_gotMsg == 42 && g_gotSize == 300);
    CHECK(f.confQueue[0] == Q_OK && f.confMsg[0] == 42);
    CHECK(f.confExited[0] == 1);

    // Niz poruka stize redom, svaka potvrda posle svog povratnog poziva.
    g_cbDelayMs = 0;
    for (int i = 0; i < 50; ++i)
        CHECK(fake_deliver(&f, Q_OK, 100 + i, i % 2 == 0 ? 0 : MAX_MESSAGE_SIZE));
    CHECK(wait_for(&f.confirmCount, 51, 5000));
    bool ordered = true;
    for (int i = 0; i < 50; ++i) {
        ordered = ordered && f.confMsg[1 + i] == 100 + i && f.confExited[1 + i] >= i + 2;
    }
    CHECK(ordered);
    CHECK(g_badPayloads == 0);

    // Red za koji pretplata nije uspela nema povratni poziv, pa ni potvrdu.
    CHECK(MqsSubscribe(Q_UNKNOWN, on_message) == R_UNKNOWN_QUEUE);
    CHECK(fake_deliver(&f, Q_UNKNOWN, 7, 10));
    CHECK(fake_deliver(&f, Q_OK, 8, 10));
    CHECK(wait_for(&f.confirmCount, 52, 3000));
    CHECK(f.confQueue[51] == Q_OK && f.confMsg[51] == 8);
    CHECK(f.confirmCount == 52);
    CHECK(g_entered == 52);

    // Obavestenja.
    CHECK(fake_notify(&f, Q_OK, 5, N_DELIVERED));       // jos nema povratnog poziva
    CHECK(fake_deliver(&f, Q_OK, 9, 5));                // kad stigne njegova potvrda, obavestenje je obradjeno
    CHECK(wait_for(&f.confirmCount, 53, 3000));
    MqsSetNotifyCallback(on_notify);
    CHECK(fake_notify(&f, Q_OK, 6, N_DELIVERED));
    CHECK(wait_for(&g_notifyCalls, 1, 3000));
    CHECK(g_notifyQueue == Q_OK && g_notifyMsg == 6 && g_notifyStatus == N_DELIVERED);
    CHECK(fake_notify(&f, Q_OK, 7, N_FAILED));
    CHECK(wait_for(&g_notifyCalls, 2, 3000));
    CHECK(g_notifyMsg == 7 && g_notifyStatus == N_FAILED);
    MqsSetNotifyCallback(NULL);

    // Poruka moze da stigne pre odgovora na pretplatu.
    CHECK(MqsSubscribe(Q_PUSH, on_message) == R_OK);
    CHECK(wait_for(&f.confirmCount, 54, 3000));
    CHECK(f.confQueue[53] == Q_PUSH && f.confMsg[53] == 77);
    CHECK(g_badPayloads == 0);
    close_session(&f);
}

//  prekid veze i isteci

struct CallThread {
    int    queueId;
    int    result;
    DWORD  elapsed;
    HANDLE handle;
};

static DWORD WINAPI call_send(LPVOID p)
{
    CallThread* c = (CallThread*)p;
    DWORD t0 = GetTickCount();
    c->result = SendMessage(c->queueId, 1, NULL, 0, false);
    c->elapsed = GetTickCount() - t0;
    return 0;
}

static void start_call(CallThread* c, int queueId)
{
    c->queueId = queueId;
    c->result = 12345;
    c->elapsed = 0;
    c->handle = CreateThread(NULL, 0, call_send, c, 0, NULL);
}

static bool join_call(CallThread* c, int ms)
{
    bool done = c->handle != NULL && WaitForSingleObject(c->handle, ms) == WAIT_OBJECT_0;
    if (c->handle != NULL && done)
        CloseHandle(c->handle);
    return done;
}

static void test_client_connection_loss()
{
    reset_callback_state();

    // Servis prekida vezu umesto da odgovori.
    {
        Fake f = {};
        CHECK(open_session(&f));
        CHECK(SendMessage(Q_DROP, 1, NULL, 0, false) == MQS_ERR_CONNECTION);
        DWORD t0 = GetTickCount();
        CHECK(SendMessage(Q_OK, 1, NULL, 0, false) == MQS_ERR_CONNECTION);
        CHECK(MqsSubscribe(Q_OK, on_message) == MQS_ERR_CONNECTION);
        CHECK(GetTickCount() - t0 < 500);
        close_session(&f);
    }

    // Servis salje okvir koji ne postoji: veza se prekida.
    {
        Fake f = {};
        CHECK(open_session(&f));
        CHECK(SendMessage(Q_GARBAGE, 1, NULL, 0, false) == MQS_ERR_CONNECTION);
        CHECK(SendMessage(Q_OK, 1, NULL, 0, false) == MQS_ERR_CONNECTION);
        close_session(&f);
    }

    // Servis se ugasi dok poziv ceka odgovor.
    {
        Fake f = {};
        CHECK(open_session(&f));
        CallThread c = {};
        start_call(&c, Q_HANG);
        CHECK(wait_for(&f.sends, 1, 3000));
        Sleep(100);
        shutdown(f.conn, SD_BOTH);
        CHECK(join_call(&c, 3000));
        CHECK(c.result == MQS_ERR_CONNECTION);
        CHECK(c.elapsed < 3000);
        close_session(&f);
    }

    // Proces se odjavljuje dok poziv ceka odgovor.
    {
        Fake f = {};
        CHECK(open_session(&f));
        CallThread c = {};
        start_call(&c, Q_HANG);
        CHECK(wait_for(&f.sends, 1, 3000));
        Sleep(100);
        MqsDisconnect();
        CHECK(join_call(&c, 3000));
        CHECK(c.result == MQS_ERR_CONNECTION);
        fake_stop(&f);
    }
}

// Prvi zahtev istekne jer servis kasni, pa se salje drugi. Kasni odgovor na prvi stize dok
// drugi ceka i ne sme da se pripise drugom.
static void timeout_then_request(int staleId, bool nextIsResend, int nextQueue, int nextId, int expected)
{
    Fake f = {};
    CHECK(open_session(&f));
    MqsSetRequestTimeout(200);
    DWORD t0 = GetTickCount();
    CHECK(SendMessage(Q_LATE, staleId, NULL, 0, false) == MQS_ERR_TIMEOUT);
    DWORD took = GetTickCount() - t0;
    CHECK(took >= 150 && took < 2000);

    MqsSetRequestTimeout(5000);
    int code = nextIsResend ? Resend(nextQueue, nextId) : SendMessage(nextQueue, nextId, NULL, 0, false);
    CHECK(code == expected);
    CHECK(SendMessage(Q_OK, 9, NULL, 0, false) == R_OK);        // veza je i dalje ispravna
    MqsSetRequestTimeout(10000);
    close_session(&f);
}

static void test_client_timeout()
{
    reset_callback_state();
    timeout_then_request(2, false, Q_UNKNOWN, 2, R_UNKNOWN_QUEUE);    // isti messageId, drugi red
    timeout_then_request(1, false, Q_LATE, 2, R_OK);                  // isti red, drugi messageId
    timeout_then_request(2, true, Q_LATE, 2, R_NOT_FOUND);            // isti red i messageId, drugi tip
}

//  vise niti

constexpr int SENDERS = 4;
constexpr int PER_SENDER = 200;

struct SenderArg {
    int base;
    int failed;
};

static DWORD WINAPI sender_thread(LPVOID p)
{
    SenderArg* a = (SenderArg*)p;
    for (int i = 0; i < PER_SENDER; ++i) {
        char buf[64];
        int id = a->base + i;
        fill_payload(buf, id, sizeof(buf));
        if (SendMessage(Q_OK, id, buf, sizeof(buf), true) != R_OK)
            ++a->failed;
    }
    return 0;
}

static void test_client_threads()
{
    reset_callback_state();
    Fake f = {};
    CHECK(open_session(&f));
    CHECK(MqsSubscribe(Q_OK, on_message) == R_OK);

    SenderArg args[SENDERS] = {};
    HANDLE threads[SENDERS] = {};
    for (int i = 0; i < SENDERS; ++i) {
        args[i].base = 10000 * (i + 1);
        threads[i] = CreateThread(NULL, 0, sender_thread, &args[i], 0, NULL);
    }
    // Dok se salje, stizu poruke i potvrde idu preko iste veze.
    const int deliveries = 100;
    for (int i = 0; i < deliveries; ++i)
        CHECK(fake_deliver(&f, Q_OK, 500 + i, 20));

    bool joined = true;
    for (int i = 0; i < SENDERS; ++i) {
        joined = joined && WaitForSingleObject(threads[i], 20000) == WAIT_OBJECT_0;
        CloseHandle(threads[i]);
    }
    CHECK(joined);
    int failed = 0;
    for (int i = 0; i < SENDERS; ++i)
        failed += args[i].failed;
    CHECK(failed == 0);
    CHECK(f.sends == SENDERS * PER_SENDER);
    CHECK(f.sendErrors == 0);
    CHECK(wait_for(&f.confirmCount, deliveries, 5000));
    CHECK(g_badPayloads == 0);
    close_session(&f);
}

// zaglavljen povratni poziv

static void test_client_stuck_callback()
{
    reset_callback_state();
    Fake f = {};
    CHECK(open_session(&f));
    CHECK(MqsSubscribe(Q_OK, on_message) == R_OK);

    g_cbBlock = CreateEvent(NULL, TRUE, FALSE, NULL);
    CHECK(fake_deliver(&f, Q_OK, 1, 10));
    CHECK(wait_for(&g_entered, 1, 3000));

    // Povratni poziv se ne vraca: odjava odustaje posle kratkog cekanja, bez rusenja.
    DWORD t0 = GetTickCount();
    MqsDisconnect();
    DWORD took = GetTickCount() - t0;
    CHECK(took < 5000);
    CHECK(SendMessage(Q_OK, 1, NULL, 0, false) == MQS_ERR_CONNECTION);
    CHECK(!MqsConnect("127.0.0.1", f.port));            // nit jos nije gotova

    SetEvent(g_cbBlock);                                // povratni poziv se vraca, nit zavrsava
    CHECK(wait_for(&g_exited, 1, 3000));
    Sleep(100);
    fake_stop(&f);
    CloseHandle(g_cbBlock);
    g_cbBlock = NULL;

    // Posle toga biblioteka ponovo radi.
    Fake g = {};
    CHECK(open_session(&g));
    CHECK(SendMessage(Q_OK, 3, NULL, 0, false) == R_OK);
    close_session(&g);
}

void test_client()
{
    CHECK(net_init());                                  // servis u testu koristi soket pre MqsConnect
    test_client_requests();
    test_client_sequential();
    test_client_deliver();
    test_client_connection_loss();
    test_client_timeout();
    test_client_threads();
    test_client_stuck_callback();
    net_cleanup();
}