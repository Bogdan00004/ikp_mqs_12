// test_td.cpp - obrada zahteva za lokalne i udaljene redove (nit TD) i rokovi potvrda (nit TT).
// Servis je ceo i pravi, a procese zamenjuju obicne veze koje citaju okvire, pa test sam bira
// kada stize potvrda prijema. U testovima za TD rok je dug, pa poruke u DLQ upisuje test;
// u testovima za TT rok je kratak i poruke u DLQ stizu isticanjem rokova.
#include <stdlib.h>
#include <string.h>
#include "common.h"
#include "buffer_pool.h"
#include "clients.h"
#include "dlq.h"
#include "link.h"
#include "net.h"
#include "pending.h"
#include "protocol.h"
#include "service.h"
#include "test_util.h"
#include "tk.h"

constexpr int TEST_POOL = 2048;
constexpr int WAIT_MS = 3000;
constexpr int QUIET_MS = 150;                  // toliko se ceka okvir koji ne sme da stigne
constexpr int MANY = 1000;
constexpr int MAX_EVENTS = 64;
constexpr int Q1 = 1;
constexpr int Q2 = 2;
constexpr int Q_NONE = 99;

static int s_queues[2] = { Q1, Q2 };

struct Event {                                 // procitan okvir servisa
    uint32_t type;
    int      queueId;
    int      messageId;
    int      code;                             // RESULT i NOTIFY
    int      count;                            // DEAD_LETTERS: broj poruka; DELIVER: velicina
    int      ids[DEAD_PART_SIZE];              // DEAD_LETTERS
    char     first;                            // DELIVER: prvi bajt sadrzaja
};

struct Conn {
    SOCKET sock;
    int    connId;
    Event  events[MAX_EVENTS];                 // procitani, a jos netrazeni okviri
    int    count;
};

static Conn s_a, s_b, s_c;

//  veze

static bool open_conn(Conn* c)
{
    memset(c, 0, sizeof(*c));
    ClientInfo before[MAX_CLIENTS] = {};
    int had = clients_snapshot(before, MAX_CLIENTS);
    c->sock = net_connect("127.0.0.1", tk_local_port());
    if (c->sock == INVALID_SOCKET)
        return false;

    DWORD t0 = GetTickCount();
    while (GetTickCount() - t0 < (DWORD)WAIT_MS) {
        ClientInfo now[MAX_CLIENTS] = {};
        int n = clients_snapshot(now, MAX_CLIENTS);
        if (n > had) {
            for (int i = 0; i < n; ++i)        // connId raste, pa je nova veza najveca
                if (now[i].connId > c->connId)
                    c->connId = now[i].connId;
            return true;
        }
        Sleep(2);
    }
    return false;
}

static void close_conn(Conn* c)
{
    if (c->sock != INVALID_SOCKET)
        closesocket(c->sock);
    c->sock = INVALID_SOCKET;
}

static bool read_event(Conn* c, Event* e)
{
    FrameHeader h = {};
    memset(e, 0, sizeof(*e));
    if (!frame_read_header(c->sock, &h))
        return false;
    e->type = h.type;
    int reqType = 0;
    char data[MAX_MESSAGE_SIZE] = {};
    switch (h.type) {
    case F_RESULT:
        return proto_read_result(c->sock, h.length, &reqType, &e->queueId, &e->messageId, &e->code);
    case F_NOTIFY:
        return proto_read_notify(c->sock, h.length, &e->queueId, &e->messageId, &e->code);
    case F_DELIVER:
        if (!proto_read_deliver(c->sock, h.length, &e->queueId, &e->messageId, data, sizeof(data), &e->count))
            return false;
        e->first = data[0];
        return true;
    case F_DEAD_LETTERS: {
        DeadPart part = {};
        if (!proto_read_dead_part(c->sock, h.length, &part))
            return false;
        e->queueId = part.queueId;
        e->count = part.count;
        for (int i = 0; i < part.count; ++i)
            e->ids[i] = part.items[i].messageId;
        proto_free_dead_part(&part);
        return true;
    }
    default:
        return false;
    }
}

// Radnici salju istovremeno, pa redosled razlicitih tipova okvira nije odredjen: okvir
// drugog tipa se cuva dok ga test ne zatrazi.
static bool next_event(Conn* c, uint32_t type, int ms, Event* out)
{
    for (int i = 0; i < c->count; ++i) {
        if (c->events[i].type != type)
            continue;
        *out = c->events[i];
        memmove(&c->events[i], &c->events[i + 1], (size_t)(c->count - i - 1) * sizeof(Event));
        --c->count;
        return true;
    }
    while (net_wait_readable(c->sock, ms) == 1) {
        if (!read_event(c, out))
            return false;
        if (out->type == type)
            return true;
        if (c->count == MAX_EVENTS)
            return false;
        c->events[c->count++] = *out;
    }
    return false;
}

static bool quiet(Conn* c, uint32_t type)
{
    Event e = {};
    return !next_event(c, type, QUIET_MS, &e);
}

//  zahtevi; vracaju kod iz odgovora servisa, -1 kad odgovora nema

static int result_of(Conn* c, int queueId, int messageId)
{
    Event e = {};
    if (!next_event(c, F_RESULT, WAIT_MS, &e) || e.queueId != queueId || e.messageId != messageId)
        return -1;
    return e.code;
}

static int subscribe(Conn* c, int queueId)
{
    return proto_send_subscribe(c->sock, queueId) ? result_of(c, queueId, 0) : -1;
}

static int send_msg(Conn* c, int queueId, int messageId, bool needAck, char mark = 'x')
{
    return proto_send_send(c->sock, queueId, messageId, needAck, &mark, 1) ? result_of(c, queueId, messageId) : -1;
}

static int resend(Conn* c, int queueId, int messageId)
{
    return proto_send_resend(c->sock, queueId, messageId) ? result_of(c, queueId, messageId) : -1;
}

static bool confirm(Conn* c, int queueId, int messageId)
{
    return proto_send_confirm(c->sock, queueId, messageId);
}

static bool delivered(Conn* c, int queueId, int messageId, char mark = 'x')
{
    Event e = {};
    return next_event(c, F_DELIVER, WAIT_MS, &e) && e.queueId == queueId && e.messageId == messageId &&
        e.count == 1 && e.first == mark;
}

static bool notified(Conn* c, int queueId, int messageId, int status)
{
    Event e = {};
    return next_event(c, F_NOTIFY, WAIT_MS, &e) && e.queueId == queueId && e.messageId == messageId &&
        e.code == status;
}

// Broj poruka u odgovoru na GET_DEAD, -1 kad odgovora nema. Prva poruka ide u *firstId.
static int dead_count(Conn* c, int queueId, int* firstId)
{
    Event e = {};
    if (!proto_send_get_dead(c->sock, queueId) || !next_event(c, F_DEAD_LETTERS, WAIT_MS, &e))
        return -1;
    if (firstId != NULL)
        *firstId = e.count > 0 ? e.ids[0] : 0;
    return e.count;
}

// Isto sto i istek poslednjeg roka: poruka prelazi iz Pending-a u DLQ, a u redu ostaje.
static bool expire_to_dlq(const Conn* c, int queueId, int messageId)
{
    PendingKey key = { c->connId, queueId, messageId };
    MsgBlock* b = pool_acquire();
    if (b == NULL)
        return false;
    b->size = 1;
    b->data[0] = 'x';
    bool ok = pending_remove(&key) && dlq_add(queueId, c->connId, messageId, b);
    block_release(b);
    return ok;
}

// Zahtev na koji nema odgovora (potvrda, odjava) obradjuje se u drugoj niti.
static bool settle(int (*value)(), int want)
{
    DWORD t0 = GetTickCount();
    while (value() != want) {
        if (GetTickCount() - t0 > (DWORD)WAIT_MS)
            return false;
        Sleep(2);
    }
    return true;
}

static void start(int T_ms = 60000)             // podrazumevano nijedan rok ne istice tokom testa
{
    memset(&g_cfg, 0, sizeof(g_cfg));
    g_cfg.serviceId = 1;
    g_cfg.T_ms = T_ms;
    g_cfg.queueIds = s_queues;
    g_cfg.queueCount = 2;
    const char* error = NULL;
    CHECK(service_start(TEST_POOL, &error));
    CHECK(open_conn(&s_a));
    CHECK(open_conn(&s_b));
    CHECK(open_conn(&s_c));
}

static void stop()
{
    close_conn(&s_a);
    close_conn(&s_b);
    close_conn(&s_c);
    CHECK(service_stop());
}

//  testovi: A je posiljalac, B primalac, C drugi proces

static void test_errors()
{
    start();
    CHECK(subscribe(&s_b, Q_NONE) == R_UNKNOWN_QUEUE);
    CHECK(send_msg(&s_a, Q_NONE, 1, false) == R_UNKNOWN_QUEUE);
    CHECK(send_msg(&s_a, Q_NONE, 1, true) == R_UNKNOWN_QUEUE);
    CHECK(resend(&s_a, Q_NONE, 1) == R_UNKNOWN_QUEUE);
    CHECK(resend(&s_a, Q1, 1) == R_NOT_FOUND);
    CHECK(proto_send_get_dead(s_a.sock, Q_NONE));
    CHECK(result_of(&s_a, Q_NONE, 0) == R_UNKNOWN_QUEUE);
    CHECK(dead_count(&s_a, Q1, NULL) == 0);

    CHECK(subscribe(&s_b, Q1) == R_OK);
    CHECK(subscribe(&s_c, Q1) == R_ALREADY_SUBSCRIBED);
    CHECK(subscribe(&s_b, Q1) == R_ALREADY_SUBSCRIBED);
    CHECK(clients_get_subscription(s_b.connId) == Q1);
    CHECK(clients_get_subscription(s_c.connId) == -1);
    CHECK(pending_count() == 0);
    CHECK(settle(pool_free_count, TEST_POOL));     // odbijene poruke ne zadrzavaju blokove
    stop();
}

static void test_no_ack()
{
    start();
    CHECK(send_msg(&s_a, Q1, 5, false, 'a') == R_OK);
    CHECK(send_msg(&s_a, Q1, 5, false, 'b') == R_OK);   // bez potvrde nema provere duplikata
    CHECK(pending_count() == 0);
    CHECK(subscribe(&s_b, Q1) == R_OK);                 // poruke koje cekaju stizu po pretplati
    CHECK(delivered(&s_b, Q1, 5, 'a'));
    CHECK(quiet(&s_b, F_DELIVER));                      // sledeca tek posle potvrde
    CHECK(confirm(&s_b, Q1, 777));                      // pogresna potvrda se ignorise
    CHECK(confirm(&s_c, Q1, 5));                        // kao i potvrda procesa koji nije pretplacen
    CHECK(quiet(&s_b, F_DELIVER));
    CHECK(confirm(&s_b, Q1, 5));
    CHECK(delivered(&s_b, Q1, 5, 'b'));
    CHECK(confirm(&s_b, Q1, 5));
    CHECK(settle(pool_free_count, TEST_POOL));
    CHECK(quiet(&s_a, F_NOTIFY));
    stop();
}

static void test_ack()
{
    start();
    CHECK(subscribe(&s_b, Q1) == R_OK);
    CHECK(send_msg(&s_a, Q1, 1, true) == R_OK);
    CHECK(delivered(&s_b, Q1, 1));
    CHECK(pending_count() == 1);
    CHECK(quiet(&s_a, F_NOTIFY));                       // isporucena je tek kad stigne potvrda
    CHECK(send_msg(&s_a, Q1, 1, true) == R_DUPLICATE);  // u isporuci
    CHECK(confirm(&s_b, Q1, 1));
    CHECK(notified(&s_a, Q1, 1, N_DELIVERED));
    CHECK(pending_count() == 0);
    CHECK(send_msg(&s_a, Q1, 1, true) == R_DUPLICATE);  // vec isporucena
    CHECK(pending_count() == 0);

    // Isti messageId drugog procesa i drugog reda nije duplikat.
    CHECK(send_msg(&s_c, Q1, 1, true) == R_OK);
    CHECK(send_msg(&s_a, Q2, 1, true) == R_OK);
    CHECK(send_msg(&s_a, Q2, 1, true) == R_DUPLICATE);  // ceka u redu
    CHECK(delivered(&s_b, Q1, 1));
    CHECK(confirm(&s_b, Q1, 1));
    CHECK(notified(&s_c, Q1, 1, N_DELIVERED));
    CHECK(quiet(&s_a, F_NOTIFY));
    CHECK(pending_count() == 1);
    CHECK(settle(pool_free_count, TEST_POOL - 1));      // ostaje samo poruka u drugom redu
    stop();
}

static void test_order()
{
    start();
    CHECK(subscribe(&s_b, Q1) == R_OK);
    int sent = 0;
    for (int i = 1; i <= MANY; ++i)
        sent += send_msg(&s_a, Q1, i, i % 2 == 0) == R_OK;
    CHECK(sent == MANY);
    int good = 0;
    for (int i = 1; i <= MANY; ++i)
        good += delivered(&s_b, Q1, i) && confirm(&s_b, Q1, i);
    CHECK(good == MANY);
    int acks = 0;
    for (int i = 2; i <= MANY; i += 2) {                // radnici mogu da ih posalju drugim redom
        Event e = {};
        acks += next_event(&s_a, F_NOTIFY, WAIT_MS, &e) && e.code == N_DELIVERED;
    }
    CHECK(acks == MANY / 2);
    CHECK(settle(pool_free_count, TEST_POOL));
    stop();
}

// Primalac se ugasi usred isporuke; sledeci dobija istu poruku, pa ostale redom.
static void test_subscriber_gone()
{
    start();
    CHECK(subscribe(&s_b, Q1) == R_OK);
    for (int i = 1; i <= 3; ++i)
        CHECK(send_msg(&s_a, Q1, i, true) == R_OK);
    CHECK(delivered(&s_b, Q1, 1));
    close_conn(&s_b);

    int code = R_ALREADY_SUBSCRIBED;                    // dok servis ne primeti odjavu
    for (int i = 0; i < 200 && code == R_ALREADY_SUBSCRIBED; ++i) {
        code = subscribe(&s_c, Q1);
        if (code == R_ALREADY_SUBSCRIBED)
            Sleep(10);
    }
    CHECK(code == R_OK);
    for (int i = 1; i <= 3; ++i) {
        CHECK(delivered(&s_c, Q1, i));
        CHECK(confirm(&s_c, Q1, i));
        CHECK(notified(&s_a, Q1, i, N_DELIVERED));
    }
    CHECK(settle(pool_free_count, TEST_POOL));
    stop();
}

// Odjava posiljaoca brise njegov Pending i DLQ; poruke u redu se i dalje isporucuju.
static void test_sender_gone()
{
    start();
    CHECK(send_msg(&s_a, Q1, 1, true) == R_OK);
    CHECK(send_msg(&s_a, Q1, 2, true) == R_OK);
    CHECK(send_msg(&s_c, Q1, 3, true) == R_OK);
    CHECK(expire_to_dlq(&s_a, Q1, 2));
    CHECK(expire_to_dlq(&s_c, Q1, 3));
    CHECK(dlq_count() == 2);
    close_conn(&s_a);
    CHECK(settle(pending_count, 0));
    CHECK(settle(dlq_count, 1));                        // ostaje poruka procesa C
    CHECK(subscribe(&s_b, Q1) == R_OK);
    for (int i = 1; i <= 3; ++i) {
        CHECK(delivered(&s_b, Q1, i));
        CHECK(confirm(&s_b, Q1, i));
    }
    CHECK(settle(pool_free_count, TEST_POOL));
    stop();
}

static void test_dead_letters()
{
    start();
    for (int i = 1; i <= 3; ++i) {
        CHECK(send_msg(&s_a, Q1, i, true) == R_OK);
        CHECK(expire_to_dlq(&s_a, Q1, i));
    }
    int first = 0;
    CHECK(dead_count(&s_a, Q1, &first) == 3 && first == 1);
    CHECK(dead_count(&s_c, Q1, NULL) == 0);             // tudje poruke se ne vide
    CHECK(dead_count(&s_a, Q2, NULL) == 0);
    CHECK(resend(&s_c, Q1, 1) == R_NOT_FOUND);
    CHECK(send_msg(&s_a, Q1, 1, true) == R_DUPLICATE);  // u DLQ je

    // Poruka je jos u redu: Resend je ponovo prati, ali je ne upisuje drugi put.
    CHECK(resend(&s_a, Q1, 1) == R_OK);
    PendingKey key = { s_a.connId, Q1, 1 };
    CHECK(pending_exists(&key, 1));
    CHECK(dlq_count() == 2);
    CHECK(resend(&s_a, Q1, 1) == R_NOT_FOUND);

    CHECK(subscribe(&s_b, Q1) == R_OK);
    CHECK(delivered(&s_b, Q1, 1));
    CHECK(confirm(&s_b, Q1, 1));
    CHECK(notified(&s_a, Q1, 1, N_DELIVERED));

    // Kasna potvrda brise poruku iz DLQ, bez novog obavestenja.
    CHECK(delivered(&s_b, Q1, 2));
    CHECK(confirm(&s_b, Q1, 2));
    CHECK(settle(dlq_count, 1));
    CHECK(quiet(&s_a, F_NOTIFY));
    CHECK(delivered(&s_b, Q1, 3));
    CHECK(confirm(&s_b, Q1, 3));
    CHECK(settle(dlq_count, 0));
    CHECK(quiet(&s_b, F_DELIVER));                      // nijedna nije stigla dva puta
    CHECK(settle(pool_free_count, TEST_POOL));
    stop();
}

// Poruka u DLQ koje u redu nema: nova se isporucuje, a vec isporucena samo potvrdjuje.
static void test_resend_outside_queue()
{
    start();
    CHECK(subscribe(&s_b, Q1) == R_OK);
    MsgBlock* b = pool_acquire();
    CHECK(b != NULL);
    if (b != NULL) {
        b->size = 1;
        b->data[0] = 'r';
        CHECK(dlq_add(Q1, s_a.connId, 10, b));
        CHECK(resend(&s_a, Q1, 10) == R_OK);
        CHECK(delivered(&s_b, Q1, 10, 'r'));
        CHECK(confirm(&s_b, Q1, 10));
        CHECK(notified(&s_a, Q1, 10, N_DELIVERED));

        CHECK(dlq_add(Q1, s_a.connId, 10, b));
        CHECK(resend(&s_a, Q1, 10) == R_OK);
        CHECK(notified(&s_a, Q1, 10, N_DELIVERED));
        CHECK(quiet(&s_b, F_DELIVER));
        CHECK(pending_count() == 0);
        CHECK(dlq_count() == 0);
        block_release(b);
    }
    CHECK(settle(pool_free_count, TEST_POOL));
    stop();
}

//  testovi za TT

constexpr int T_TT = 100;
constexpr int TT_SLACK_MS = 2000;               // koliko kasnije od 4*T sme da stigne FAILED
constexpr int TT_MANY = 300;                    // vise od jednog paketa akcija TT-a
constexpr int T_TT_MANY = 500;                  // duzi rok, da slanje svih poruka stane pre prvog isteka

// Ceka obavestenje i meri koliko je proslo od t0.
static bool notified_after(Conn* c, int queueId, int messageId, int status, DWORD t0, DWORD* ms)
{
    Event e = {};
    bool ok = next_event(c, F_NOTIFY, MAX_SENDS * T_TT + TT_SLACK_MS, &e) && e.queueId == queueId &&
        e.messageId == messageId && e.code == status;
    *ms = GetTickCount() - t0;
    return ok;
}

// Bez primaoca: posle 4 isteka roka FAILED, poruka je u DLQ, a Resend pokrece novi ciklus.
static void test_tt_no_subscriber()
{
    start(T_TT);
    DWORD t0 = GetTickCount();
    CHECK(send_msg(&s_a, Q1, 1, true) == R_OK);
    DWORD ms = 0;
    CHECK(notified_after(&s_a, Q1, 1, N_FAILED, t0, &ms));
    CHECK(ms + 20 >= (DWORD)(MAX_SENDS * T_TT));        // ne pre cetvrtog roka (tik sata je ~16 ms)
    CHECK(pending_count() == 0);
    CHECK(dlq_count() == 1);
    int first = 0;
    CHECK(dead_count(&s_a, Q1, &first) == 1 && first == 1);
    CHECK(send_msg(&s_a, Q1, 1, true) == R_DUPLICATE);  // u DLQ je

    // Resend: poruka se ponovo prati od prvog roka i ponovo zavrsi u DLQ.
    t0 = GetTickCount();
    CHECK(resend(&s_a, Q1, 1) == R_OK);
    CHECK(dlq_count() == 0);
    CHECK(notified_after(&s_a, Q1, 1, N_FAILED, t0, &ms));
    CHECK(ms + 20 >= (DWORD)(MAX_SENDS * T_TT));
    CHECK(settle(dlq_count, 1));

    // Resend, pa primalac stize pre roka: DELIVERED, bez FAILED.
    CHECK(resend(&s_a, Q1, 1) == R_OK);
    CHECK(subscribe(&s_b, Q1) == R_OK);
    CHECK(delivered(&s_b, Q1, 1));
    CHECK(confirm(&s_b, Q1, 1));
    CHECK(notified(&s_a, Q1, 1, N_DELIVERED));
    Sleep(MAX_SENDS * T_TT + QUIET_MS);
    CHECK(quiet(&s_a, F_NOTIFY));
    CHECK(pending_count() == 0 && dlq_count() == 0);
    CHECK(settle(pool_free_count, TEST_POOL));
    stop();
}

// Primalac potvrdi pre roka: DELIVERED i nista posle; primalac koji ne potvrdi: FAILED,
// a kasna potvrda brise poruku iz DLQ bez novog obavestenja.
static void test_tt_subscriber()
{
    start(T_TT);
    CHECK(subscribe(&s_b, Q1) == R_OK);
    CHECK(send_msg(&s_a, Q1, 1, true) == R_OK);
    CHECK(delivered(&s_b, Q1, 1));
    CHECK(confirm(&s_b, Q1, 1));
    CHECK(notified(&s_a, Q1, 1, N_DELIVERED));
    Sleep(MAX_SENDS * T_TT + QUIET_MS);
    CHECK(quiet(&s_a, F_NOTIFY));
    CHECK(dlq_count() == 0);

    DWORD t0 = GetTickCount();
    CHECK(send_msg(&s_a, Q1, 2, true) == R_OK);
    CHECK(delivered(&s_b, Q1, 2));                      // primalac je dobio, ali ne potvrdjuje
    DWORD ms = 0;
    CHECK(notified_after(&s_a, Q1, 2, N_FAILED, t0, &ms));
    CHECK(settle(dlq_count, 1));
    CHECK(confirm(&s_b, Q1, 2));
    CHECK(settle(dlq_count, 0));
    CHECK(quiet(&s_a, F_NOTIFY));
    CHECK(pending_count() == 0);
    CHECK(settle(pool_free_count, TEST_POOL));
    stop();
}

// Vise poruka nego sto TT obradi u jednom paketu: svaka dobije tacno jedno FAILED.
static void test_tt_many()
{
    start(T_TT_MANY);
    int sent = 0;
    for (int i = 1; i <= TT_MANY; ++i)
        sent += send_msg(&s_a, Q2, i, true) == R_OK;
    CHECK(sent == TT_MANY);

    static unsigned char seen[TT_MANY + 1];
    memset(seen, 0, sizeof(seen));
    int failed = 0, wrong = 0;
    for (int i = 0; i < TT_MANY; ++i) {
        Event e = {};
        if (!next_event(&s_a, F_NOTIFY, MAX_SENDS * T_TT_MANY + TT_SLACK_MS, &e))
            break;
        if (e.queueId != Q2 || e.code != N_FAILED || e.messageId < 1 || e.messageId > TT_MANY || seen[e.messageId])
            ++wrong;
        else {
            seen[e.messageId] = 1;
            ++failed;
        }
    }
    CHECK(failed == TT_MANY);
    CHECK(wrong == 0);
    CHECK(quiet(&s_a, F_NOTIFY));
    CHECK(pending_count() == 0);
    CHECK(dlq_count() == TT_MANY);
    int first = 0;
    CHECK(dead_count(&s_a, Q2, &first) == DEAD_PART_SIZE && first == 1);   // prvi deo odgovora
    close_conn(&s_a);                                   // odjava posiljaoca prazni DLQ
    CHECK(settle(dlq_count, 0));
    CHECK(settle(pool_free_count, TEST_POOL - TT_MANY)); // poruke su i dalje u redu
    stop();
}

// Gasenje dok TT spava do dalekog roka i dok nema nijednog roka.
static void test_tt_shutdown()
{
    start(600000);
    CHECK(send_msg(&s_a, Q1, 1, true) == R_OK);
    CHECK(pending_count() == 1);
    DWORD t0 = GetTickCount();
    stop();
    CHECK(GetTickCount() - t0 < 2000);

    start(T_TT);
    t0 = GetTickCount();
    stop();
    CHECK(GetTickCount() - t0 < 2000);
}

//  testovi za udaljene redove: drugi servis glumi test preko obicnog soketa

constexpr int R1 = 10;                          // red na drugom servisu
constexpr int PEER_CONN = 5000;                 // oznaka posiljaoca na drugom servisu
constexpr int BIG_LIMIT = 100000;               // najvise velikih poruka koje se salju dok se veza ne napuni
constexpr int PROBE_BATCH = 256;                // posle koliko poruka se proverava da li okviri cekaju u PO
constexpr int PROBE_PAUSE_MS = 20;              // pauza pre provere, da TS stigne da posalje sve sto moze
constexpr int TICK_MS = 20;

struct Frame {                                  // MSG ili ACK procitan sa veze
    uint32_t type;
    int      queueId;
    int      messageId;
    int      connId;
    bool     needAck;
    char     first;
};

static SOCKET join_peer()
{
    int remote[1] = { R1 };
    FrameHeader h = {};
    int id = 0, count = 0;
    static int ids[MAX_HELLO_QUEUES];
    SOCKET p = net_connect("127.0.0.1", link_local_port());
    CHECK(p != INVALID_SOCKET);
    CHECK(net_wait_readable(p, WAIT_MS) == 1 && frame_read_header(p, &h) && h.type == F_HELLO &&
        proto_read_hello(p, h.length, &id, ids, MAX_HELLO_QUEUES, &count));
    CHECK(proto_send_hello(p, 2, remote, 1));
    DWORD t0 = GetTickCount();
    while (!link_is_up() && GetTickCount() - t0 < (DWORD)WAIT_MS)
        Sleep(2);
    CHECK(link_is_up());
    return p;
}

static void drop_peer(SOCKET p)
{
    closesocket(p);
    DWORD t0 = GetTickCount();
    while (link_is_up() && GetTickCount() - t0 < (DWORD)WAIT_MS)
        Sleep(2);
    CHECK(!link_is_up());
}

static bool read_frame(SOCKET p, int ms, Frame* f)
{
    FrameHeader h = {};
    memset(f, 0, sizeof(*f));
    if (net_wait_readable(p, ms) != 1 || !frame_read_header(p, &h))
        return false;
    f->type = h.type;
    if (h.type == F_ACK)
        return proto_read_ack(p, h.length, &f->queueId, &f->messageId, &f->connId);
    InMsg m = {};
    if (h.type != F_MSG || !proto_read_msg(p, h.length, &m))
        return false;
    f->queueId = m.queueId;
    f->messageId = m.messageId;
    f->connId = m.senderConnId;
    f->needAck = m.needAck;
    if (m.block != NULL) {
        f->first = m.block->data[0];
        block_release(m.block);
    }
    return true;
}

static bool got_msg(SOCKET p, int messageId, Frame* f)
{
    return read_frame(p, WAIT_MS, f) && f->type == F_MSG && f->queueId == R1 && f->messageId == messageId;
}

static bool got_ack(SOCKET p, int messageId, int connId)
{
    Frame f = {};
    return read_frame(p, WAIT_MS, &f) && f.type == F_ACK && f.queueId == Q1 && f.messageId == messageId &&
        f.connId == connId;
}

// Poruka drugog servisa za lokalni red.
static bool peer_msg(SOCKET p, int queueId, int messageId, int connId, bool needAck)
{
    static MsgBlock block;                      // nije iz pool-a, sluzi samo za slanje
    block.size = 1;
    block.data[0] = 'x';
    OutFrame f = {};
    f.type = OUT_MSG;
    f.queueId = queueId;
    f.messageId = messageId;
    f.senderServiceId = 2;
    f.senderConnId = connId;
    f.needAck = needAck;
    f.block = &block;
    return proto_send_msg(p, &f);
}

static void test_remote_send()
{
    start();
    CHECK(send_msg(&s_a, R1, 1, true) == R_UNKNOWN_QUEUE);      // redovi drugog servisa jos nisu poznati
    SOCKET p = join_peer();
    Frame f = {};
    CHECK(send_msg(&s_a, R1, 1, false, 'n') == R_OK);
    CHECK(got_msg(p, 1, &f) && !f.needAck && f.first == 'n');
    CHECK(pending_count() == 0);

    CHECK(send_msg(&s_a, R1, 1, true, 'p') == R_OK);
    CHECK(got_msg(p, 1, &f) && f.needAck && f.first == 'p');
    CHECK(send_msg(&s_a, R1, 1, true) == R_DUPLICATE);
    CHECK(quiet(&s_a, F_NOTIFY));                               // isporucena je tek kad stigne ACK
    CHECK(proto_send_ack(p, R1, 1, f.connId + 1));              // ACK za drugog posiljaoca
    CHECK(proto_send_ack(p, R1, 2, f.connId));                  // i za drugu poruku se ignorise
    CHECK(quiet(&s_a, F_NOTIFY));
    CHECK(pending_count() == 1);
    CHECK(proto_send_ack(p, R1, 1, f.connId));
    CHECK(proto_send_ack(p, R1, 1, f.connId));                  // ponovljen ACK
    CHECK(notified(&s_a, R1, 1, N_DELIVERED));
    CHECK(quiet(&s_a, F_NOTIFY));
    CHECK(pending_count() == 0);

    // Isti messageId dva procesa: svaki ACK stize svom posiljaocu.
    Frame g = {};
    CHECK(send_msg(&s_a, R1, 7, true) == R_OK);
    CHECK(got_msg(p, 7, &f));
    CHECK(send_msg(&s_c, R1, 7, true) == R_OK);
    CHECK(got_msg(p, 7, &g) && g.connId != f.connId);
    CHECK(proto_send_ack(p, R1, 7, g.connId));
    CHECK(notified(&s_c, R1, 7, N_DELIVERED));
    CHECK(quiet(&s_a, F_NOTIFY));

    close_conn(&s_a);                                           // odjava posiljaoca prazni Pending
    CHECK(settle(pending_count, 0));
    CHECK(proto_send_ack(p, R1, 7, f.connId));
    CHECK(settle(pool_free_count, TEST_POOL));
    CHECK(subscribe(&s_b, R1) == R_UNKNOWN_QUEUE);              // pretplata je samo na lokalni red
    closesocket(p);
    stop();
}

// Cita cetiri slanja iste poruke i proverava razmake; petog nema.
static void four_sends(SOCKET p, int messageId, Frame* f)
{
    DWORD last = 0;
    for (int i = 0; i < MAX_SENDS; ++i) {
        CHECK(got_msg(p, messageId, f));
        DWORD now = GetTickCount();
        if (i > 0)
            CHECK(now - last + TICK_MS >= (DWORD)T_TT);
        last = now;
    }
}

static void test_remote_dlq()
{
    start(T_TT);
    SOCKET p = join_peer();
    Frame f = {};
    CHECK(send_msg(&s_a, R1, 1, true) == R_OK);
    four_sends(p, 1, &f);
    CHECK(notified(&s_a, R1, 1, N_FAILED));
    CHECK(net_wait_readable(p, 2 * T_TT) == 0);
    int first = 0;
    CHECK(dead_count(&s_a, R1, &first) == 1 && first == 1);
    CHECK(send_msg(&s_a, R1, 1, true) == R_DUPLICATE);          // u DLQ je
    CHECK(resend(&s_a, R1, 2) == R_NOT_FOUND);
    CHECK(resend(&s_a, R1, 1) == R_OK);                         // novi ciklus od cetiri slanja
    CHECK(dlq_count() == 0);
    four_sends(p, 1, &f);
    CHECK(notified(&s_a, R1, 1, N_FAILED));

    CHECK(settle(dlq_count, 1));
    CHECK(proto_send_ack(p, R1, 1, f.connId));                  // kasni ACK samo prazni DLQ
    CHECK(settle(dlq_count, 0));
    CHECK(quiet(&s_a, F_NOTIFY));

    CHECK(send_msg(&s_a, R1, 2, true) == R_OK);
    four_sends(p, 2, &f);
    CHECK(notified(&s_a, R1, 2, N_FAILED));
    CHECK(resend(&s_a, R1, 2) == R_OK);
    CHECK(got_msg(p, 2, &f));
    CHECK(proto_send_ack(p, R1, 2, f.connId));
    CHECK(notified(&s_a, R1, 2, N_DELIVERED));
    CHECK(pending_count() == 0 && dlq_count() == 0);
    CHECK(settle(pool_free_count, TEST_POOL));
    closesocket(p);
    stop();
}

static void test_remote_receive()
{
    start();
    SOCKET p = join_peer();
    CHECK(subscribe(&s_b, Q1) == R_OK);
    CHECK(peer_msg(p, Q_NONE, 1, PEER_CONN, true));             // red ne postoji: bez odgovora
    CHECK(peer_msg(p, Q1, 1, PEER_CONN, true));
    CHECK(delivered(&s_b, Q1, 1));
    CHECK(peer_msg(p, Q1, 1, PEER_CONN, true));                 // ponovljena dok je u isporuci
    CHECK(net_wait_readable(p, QUIET_MS) == 0);                 // ACK tek posle potvrde primaoca
    CHECK(confirm(&s_b, Q1, 1));
    CHECK(got_ack(p, 1, PEER_CONN));
    CHECK(quiet(&s_b, F_DELIVER));

    CHECK(peer_msg(p, Q1, 1, PEER_CONN, true));                 // prvi ACK izgubljen: ide ponovo
    CHECK(got_ack(p, 1, PEER_CONN));
    CHECK(quiet(&s_b, F_DELIVER));

    CHECK(peer_msg(p, Q1, 1, PEER_CONN + 1, true));             // drugi posiljalac nije duplikat
    CHECK(delivered(&s_b, Q1, 1));
    CHECK(confirm(&s_b, Q1, 1));
    CHECK(got_ack(p, 1, PEER_CONN + 1));

    CHECK(peer_msg(p, Q1, 2, PEER_CONN, false));                // bez potvrde nema ni ACK-a
    CHECK(delivered(&s_b, Q1, 2));
    CHECK(confirm(&s_b, Q1, 2));
    CHECK(net_wait_readable(p, QUIET_MS) == 0);
    CHECK(settle(pool_free_count, TEST_POOL));
    closesocket(p);
    stop();
}

// Pun pool: poruka se odbacuje bez odgovora, a ponovljena se isporucuje.
static void test_remote_full_pool()
{
    start();
    SOCKET p = join_peer();
    CHECK(subscribe(&s_b, Q1) == R_OK);
    static MsgBlock* held[TEST_POOL];
    int n = 0;
    while (n < TEST_POOL && (held[n] = pool_acquire()) != NULL)
        ++n;
    CHECK(n == TEST_POOL);
    CHECK(peer_msg(p, Q1, 1, PEER_CONN, true));
    CHECK(quiet(&s_b, F_DELIVER));
    CHECK(link_is_up());
    for (int i = 0; i < n; ++i)
        block_release(held[i]);
    CHECK(peer_msg(p, Q1, 1, PEER_CONN, true));
    CHECK(delivered(&s_b, Q1, 1));
    CHECK(confirm(&s_b, Q1, 1));
    CHECK(got_ack(p, 1, PEER_CONN));
    CHECK(settle(pool_free_count, TEST_POOL));
    closesocket(p);
    stop();
}

// Prekid veze: bez potvrde R_LINK_DOWN; sa potvrdom se ceka, pa DELIVERED ako se veza vrati
// pre 4*T, a FAILED ako se ne vrati.
static void test_remote_link_down()
{
    constexpr int T = 400;
    start(T);
    drop_peer(join_peer());
    CHECK(send_msg(&s_a, R1, 1, false) == R_LINK_DOWN);
    CHECK(send_msg(&s_a, R1, 1, true) == R_OK);
    Sleep(T / 2);
    SOCKET p = join_peer();
    Frame f = {};
    CHECK(got_msg(p, 1, &f));
    CHECK(proto_send_ack(p, R1, 1, f.connId));
    CHECK(notified(&s_a, R1, 1, N_DELIVERED));
    drop_peer(p);

    CHECK(send_msg(&s_a, R1, 2, true) == R_OK);
    CHECK(notified(&s_a, R1, 2, N_FAILED));
    CHECK(settle(dlq_count, 1));
    p = join_peer();
    CHECK(resend(&s_a, R1, 2) == R_OK);
    CHECK(got_msg(p, 2, &f));
    CHECK(proto_send_ack(p, R1, 2, f.connId));
    CHECK(notified(&s_a, R1, 2, N_DELIVERED));
    CHECK(settle(pool_free_count, TEST_POOL));
    closesocket(p);
    stop();
}

// Drugi servis ne cita, pa okviri cekaju u PO: rok poruke ne tece dok nije poslata.
static void test_remote_loaded_output()
{
    start(T_TT);
    SOCKET p = join_peer();
    int rcvBuf = 1024;
    setsockopt(p, SOL_SOCKET, SO_RCVBUF, (const char*)&rcvBuf, sizeof(rcvBuf));
    static char big[MAX_MESSAGE_SIZE];
    int sent = 0;                               // koliko staje u TCP bafere zavisi od sistema, pa se salje dok okviri ne ostanu u PO
    while (sent < BIG_LIMIT && proto_send_send(s_a.sock, R1, sent + 1, false, big, sizeof(big)) &&
        result_of(&s_a, R1, sent + 1) == R_OK) {
        ++sent;
        if (sent % PROBE_BATCH == 0) {
            Sleep(PROBE_PAUSE_MS);
            if (pool_free_count() <= TEST_POOL - PROBE_BATCH / 2)
                break;
        }
    }
    CHECK(sent > 0 && pool_free_count() < TEST_POOL);
    const int lastId = sent + 1;
    CHECK(send_msg(&s_a, R1, lastId, true) == R_OK);
    Sleep(MAX_SENDS * T_TT + QUIET_MS);
    CHECK(pending_count() == 1 && pending_next_deadline() == 0);        // jos ceka u PO
    CHECK(quiet(&s_a, F_NOTIFY));

    Frame f = {};
    int good = 0;
    for (int i = 1; i <= sent; ++i)
        good += got_msg(p, i, &f);
    CHECK(good == sent);
    CHECK(got_msg(p, lastId, &f));
    CHECK(proto_send_ack(p, R1, lastId, f.connId));
    CHECK(notified(&s_a, R1, lastId, N_DELIVERED));
    CHECK(settle(pool_free_count, TEST_POOL));
    closesocket(p);
    stop();
}

// ACK stigne pre nego sto TS postavi rok: poruka ne ostaje u Pending-u i ne salje se opet.
static void test_remote_early_ack()
{
    _putenv_s("MQS_TEST_TS_DELAY_MS", "300");
    start(T_TT);
    _putenv_s("MQS_TEST_TS_DELAY_MS", "");
    SOCKET p = join_peer();
    Frame f = {};
    CHECK(send_msg(&s_a, R1, 1, true) == R_OK);
    CHECK(got_msg(p, 1, &f));
    CHECK(pending_next_deadline() == 0);
    CHECK(proto_send_ack(p, R1, 1, f.connId));
    CHECK(notified(&s_a, R1, 1, N_DELIVERED));
    CHECK(net_wait_readable(p, 300 + MAX_SENDS * T_TT) == 0);
    CHECK(quiet(&s_a, F_NOTIFY));
    CHECK(pending_count() == 0 && pending_next_deadline() == 0);
    CHECK(settle(pool_free_count, TEST_POOL));
    closesocket(p);
    stop();
}

void test_td_remote()
{
    CHECK(net_init());
    test_remote_send();
    test_remote_dlq();
    test_remote_receive();
    test_remote_full_pool();
    test_remote_link_down();
    test_remote_loaded_output();
    test_remote_early_ack();
    net_cleanup();
}

void test_tt()
{
    CHECK(net_init());
    test_tt_no_subscriber();
    test_tt_subscriber();
    test_tt_many();
    test_tt_shutdown();
    net_cleanup();
}

void test_td()
{
    CHECK(net_init());
    test_errors();
    test_no_ack();
    test_ack();
    test_order();
    test_subscriber_gone();
    test_sender_gone();
    test_dead_letters();
    test_resend_outside_queue();
    net_cleanup();
}
