// test_link.cpp - veza izmedju servisa (niti TS i TV).
// Servis je ceo i pravi, a drugi servis glumi test preko obicnog soketa, pa sam bira kada
// salje HELLO, sta je u njemu i kada se veza prekida.
#include <stdlib.h>
#include <string.h>
#include "common.h"
#include "buffer_pool.h"
#include "link.h"
#include "net.h"
#include "pending.h"
#include "protocol.h"
#include "remote_queues.h"
#include "ring_buffer.h"
#include "service.h"
#include "test_util.h"

constexpr int TEST_POOL = 2048;
constexpr int WAIT_MS = 5000;
constexpr int QUIET_MS = 300;
constexpr int T_LINK = 200;
constexpr int TICK_MS = 20;                    // tik sistemskog sata je ~16 ms
constexpr int MAX_PROBE = 100000;              // najvise poruka koje se salju dok se veza ne napuni
constexpr int PROBE_BATCH = 256;               // posle koliko poruka se proverava da li okviri cekaju u PO
constexpr int PROBE_PAUSE_MS = 20;             // pauza pre provere, da TS stigne da posalje sve sto moze
constexpr int SLACK_MS = 400;
constexpr int SENDER_CONN = 777;               // ID veze posiljaoca koji ne postoji u tabeli procesa
constexpr DWORD STOP_LIMIT_MS = 2000;

static int s_queues[2] = { 1, 2 };
static int s_remote[2] = { 10, 11 };

static void start(int serviceId, int T_ms, int peerPort)
{
    memset(&g_cfg, 0, sizeof(g_cfg));
    g_cfg.serviceId = serviceId;
    g_cfg.T_ms = T_ms;
    g_cfg.peerPort = peerPort;                 // servis 1 sa 0: sistem bira slobodan port
    strcpy(g_cfg.peerHost, "127.0.0.1");
    g_cfg.queueIds = s_queues;
    g_cfg.queueCount = 2;
    const char* error = NULL;
    CHECK(service_start(TEST_POOL, &error));
}

static void stop()
{
    DWORD t0 = GetTickCount();
    CHECK(service_stop());
    CHECK(GetTickCount() - t0 < STOP_LIMIT_MS);
    CHECK(!link_is_up());
    CHECK(link_local_port() == -1);
}

static bool wait_up(bool want)
{
    DWORD t0 = GetTickCount();
    while (link_is_up() != want) {
        if (GetTickCount() - t0 > (DWORD)WAIT_MS)
            return false;
        Sleep(2);
    }
    return true;
}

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

static bool read_hello(SOCKET s, int wantServiceId)
{
    FrameHeader h = {};
    int id = 0, count = 0;
    static int ids[MAX_HELLO_QUEUES];
    return net_wait_readable(s, WAIT_MS) == 1 && frame_read_header(s, &h) && h.type == F_HELLO &&
        proto_read_hello(s, h.length, &id, ids, MAX_HELLO_QUEUES, &count) &&
        id == wantServiceId && count == 2 && ids[0] == s_queues[0] && ids[1] == s_queues[1];
}

// Test kao servis 2: povezuje se na servis 1 i razmenjuje HELLO.
static SOCKET join(int serviceId, const int* ids, int count)
{
    SOCKET s = net_connect("127.0.0.1", link_local_port());
    CHECK(s != INVALID_SOCKET);
    CHECK(read_hello(s, 1));
    CHECK(proto_send_hello(s, serviceId, ids, count));
    return s;
}

// Servis je zatvorio vezu, a pre toga nije poslao nista.
static bool closed(SOCKET s)
{
    char c = 0;
    return net_wait_readable(s, WAIT_MS) == 1 && recv(s, &c, 1, 0) <= 0;
}

static bool read_msg(SOCKET s, int ms, InMsg* m)
{
    FrameHeader h = {};
    return net_wait_readable(s, ms) == 1 && frame_read_header(s, &h) && h.type == F_MSG &&
        proto_read_msg(s, h.length, m);
}

// Cita MSG i odmah oslobadja njegov sadrzaj.
static bool got_msg(SOCKET s, int messageId)
{
    InMsg m = {};
    if (!read_msg(s, WAIT_MS, &m))
        return false;
    if (m.block != NULL)
        block_release(m.block);
    return m.messageId == messageId;
}

// Isto sto radi slanje ka udaljenom redu: Pending za poruku sa potvrdom, pa okvir u PO.
static bool post_msg(int messageId, bool needAck, int size = 1)
{
    MsgBlock* b = pool_acquire();
    if (b == NULL)
        return false;
    b->size = size;
    memset(b->data, 'x', (size_t)size);
    PendingKey key = { SENDER_CONN, s_remote[0], messageId };
    OutFrame f = {};
    f.type = OUT_MSG;
    f.queueId = s_remote[0];
    f.messageId = messageId;
    f.senderServiceId = g_cfg.serviceId;
    f.senderConnId = SENDER_CONN;
    f.needAck = needAck;
    f.sendNo = 1;
    f.block = b;
    if ((!needAck || pending_add(&key, b, false)) && ring_push(g_po, &f))
        return true;                           // referenca je presla na TS
    block_release(b);
    return false;
}

//  uspostavljanje i prekid

static void test_hello()
{
    start(1, 60000, 0);
    CHECK(!link_is_up());
    CHECK(!remote_has(10));

    SOCKET p = join(2, s_remote, 2);
    CHECK(wait_up(true));
    CHECK(remote_has(10) && remote_has(11) && !remote_has(1) && !remote_has(12));

    closesocket(p);
    CHECK(wait_up(false));
    CHECK(remote_has(10) && remote_has(11));   // spisak se pamti tokom prekida

    int other[1] = { 12 };                     // servis 2 se vratio sa drugim redovima
    p = join(2, other, 1);
    CHECK(wait_up(true));
    CHECK(remote_has(12) && !remote_has(10));

    CHECK(proto_send_hello(p, 2, other, 1));   // HELLO sme da bude samo prvi okvir
    CHECK(wait_up(false));
    CHECK(closed(p));
    closesocket(p);
    stop();
}

static void test_reject()
{
    start(1, 60000, 0);
    int conflict[2] = { 10, 2 };
    SOCKET p = join(2, conflict, 2);           // red 2 postoji i na servisu 1
    CHECK(closed(p));
    CHECK(!link_is_up() && !remote_has(10));
    closesocket(p);

    p = join(1, s_remote, 2);                  // isti ID servisa
    CHECK(closed(p));
    CHECK(!link_is_up() && !remote_has(10));
    closesocket(p);

    p = net_connect("127.0.0.1", link_local_port());
    CHECK(p != INVALID_SOCKET && read_hello(p, 1));
    CHECK(proto_send_ack(p, 1, 1, 1));         // prvi okvir nije HELLO
    CHECK(closed(p));
    CHECK(!link_is_up());
    closesocket(p);

    p = join(2, s_remote, 2);                  // posle odbijanja ispravan servis prolazi
    CHECK(wait_up(true));
    closesocket(p);
    stop();
}

static void test_port_taken()
{
    SOCKET taken = net_listen(NULL, 0, 1);
    memset(&g_cfg, 0, sizeof(g_cfg));
    g_cfg.serviceId = 1;
    g_cfg.T_ms = 1000;
    g_cfg.peerPort = net_local_port(taken);
    g_cfg.queueIds = s_queues;
    g_cfg.queueCount = 2;
    const char* error = NULL;
    CHECK(!service_start(TEST_POOL, &error) && error != NULL);
    CHECK(link_local_port() == -1);
    closesocket(taken);
}

// Servis 2: povezuje se sam, i ponovo posle prekida.
static void test_connecting_side()
{
    SOCKET l = net_listen("127.0.0.1", 0, 1);
    int port = net_local_port(l);
    start(2, 60000, port);
    for (int i = 0; i < 2; ++i) {
        CHECK(net_wait_readable(l, WAIT_MS) == 1);
        SOCKET p = accept(l, NULL, NULL);
        CHECK(p != INVALID_SOCKET);
        CHECK(read_hello(p, 2));
        CHECK(proto_send_hello(p, 1, s_remote, 2));
        CHECK(wait_up(true));
        CHECK(remote_has(10));
        closesocket(p);
        CHECK(wait_up(false));
    }
    stop();
    closesocket(l);

    start(2, 60000, port);                     // na portu vise niko ne slusa
    Sleep(QUIET_MS);
    CHECK(!link_is_up());
    stop();
}

// Gasenje u svakom stanju veze mora da bude brzo.
static void test_shutdown()
{
    start(1, 60000, 0);                        // niko se nije povezao
    stop();

    start(1, 60000, 0);                        // drugi servis cuti umesto da posalje HELLO
    SOCKET p = net_connect("127.0.0.1", link_local_port());
    CHECK(p != INVALID_SOCKET && read_hello(p, 1));
    stop();
    CHECK(closed(p));
    closesocket(p);

    start(1, 60000, 0);                        // pola zaglavlja okvira
    p = join(2, s_remote, 2);
    CHECK(wait_up(true));
    CHECK(net_send_all(p, "abc", 3));
    Sleep(SELECT_TIMEOUT_MS);
    stop();
    CHECK(closed(p));
    closesocket(p);

    start(1, 60000, 0);                        // TS je blokiran jer drugi servis ne cita
    p = join(2, s_remote, 2);
    CHECK(wait_up(true));
    int rcvBuf = 1024;
    setsockopt(p, SOL_SOCKET, SO_RCVBUF, (const char*)&rcvBuf, sizeof(rcvBuf));
    int posted = 0;                            // koliko staje u TCP bafere zavisi od sistema, pa se salje dok okviri ne ostanu u PO
    for (int i = 1; i <= MAX_PROBE; ++i) {
        posted += post_msg(i, false, MAX_MESSAGE_SIZE);
        if (i % PROBE_BATCH == 0) {
            Sleep(PROBE_PAUSE_MS);
            if (pool_free_count() <= TEST_POOL - PROBE_BATCH / 2)
                break;
        }
    }
    CHECK(posted > 0);
    Sleep(QUIET_MS);
    CHECK(pool_free_count() < TEST_POOL);      // okviri cekaju u PO
    stop();
    closesocket(p);
}

//  slanje i citanje okvira

static void test_frames()
{
    start(1, 60000, 0);
    SOCKET p = join(2, s_remote, 2);
    CHECK(wait_up(true));

    CHECK(post_msg(5, false, 100));
    InMsg m = {};
    CHECK(read_msg(p, WAIT_MS, &m));
    CHECK(m.queueId == 10 && m.messageId == 5 && m.senderServiceId == 1 && (m.senderConnId - SENDER_CONN) % 128 == 0 && !m.needAck);
    CHECK(m.block != NULL && m.block->size == 100 && m.block->data[99] == 'x');
    if (m.block != NULL)
        block_release(m.block);

    OutFrame ack = {};
    ack.type = OUT_ACK;
    ack.queueId = 1;
    ack.messageId = 6;
    ack.senderConnId = 44;
    CHECK(ring_push(g_po, &ack));
    FrameHeader h = {};
    int q = 0, id = 0, conn = 0;
    CHECK(net_wait_readable(p, WAIT_MS) == 1 && frame_read_header(p, &h) && h.type == F_ACK);
    CHECK(proto_read_ack(p, h.length, &q, &id, &conn) && q == 1 && id == 6 && conn == 44);

    // Poruka koja vise nije u Pending-u se ne salje.
    CHECK(post_msg(7, true));
    CHECK(got_msg(p, 7));
    PendingKey key = { SENDER_CONN, 10, 7 };
    CHECK(pending_remove(&key));
    OutFrame stale = {};
    stale.type = OUT_MSG;
    stale.queueId = 10;
    stale.messageId = 7;
    stale.senderConnId = SENDER_CONN;
    stale.needAck = true;
    stale.sendNo = 2;
    stale.block = pool_acquire();
    CHECK(stale.block != NULL && ring_push(g_po, &stale));
    CHECK(net_wait_readable(p, QUIET_MS) == 0);

    // Okviri drugog servisa se citaju, a veza ostaje.
    MsgBlock* b = pool_acquire();
    CHECK(b != NULL);
    if (b != NULL) {
        b->size = MAX_MESSAGE_SIZE;
        memset(b->data, 'y', MAX_MESSAGE_SIZE);
        OutFrame in = {};
        in.type = OUT_MSG;
        in.queueId = 99;                       // red koji ne postoji
        in.senderServiceId = 2;
        in.block = b;
        int sent = 0;
        for (int i = 0; i < 100; ++i) {
            in.messageId = i;
            sent += proto_send_msg(p, &in) && proto_send_ack(p, 10, i, SENDER_CONN);
        }
        CHECK(sent == 100);
        block_release(b);
    }
    Sleep(QUIET_MS);
    CHECK(link_is_up());
    CHECK(settle(pool_free_count, TEST_POOL));
    closesocket(p);
    stop();
}

// Bez ACK-a: tacno 4 slanja u razmacima od oko T, pa poruka izlazi iz Pending-a.
static void test_retries()
{
    start(1, T_LINK, 0);
    SOCKET p = join(2, s_remote, 2);
    CHECK(wait_up(true));
    CHECK(post_msg(1, true));
    DWORD last = 0;
    for (int i = 0; i < MAX_SENDS; ++i) {
        CHECK(got_msg(p, 1));
        DWORD now = GetTickCount();
        if (i > 0)
            CHECK(now - last + TICK_MS >= (DWORD)T_LINK && now - last < (DWORD)(T_LINK + SLACK_MS));
        last = now;
    }
    CHECK(settle(pending_count, 0));
    CHECK(net_wait_readable(p, T_LINK + QUIET_MS) == 0);
    CHECK(settle(pool_free_count, TEST_POOL));
    closesocket(p);
    stop();
}

// Bez veze: poruka bez potvrde se odbacuje, a sa potvrdom trosi pokusaje kao i obicno.
// Kad se veza vrati pre poslednjeg roka, sledece slanje stize.
static void test_no_link()
{
    start(1, T_LINK, 0);
    CHECK(post_msg(1, false));
    CHECK(settle(pool_free_count, TEST_POOL));

    DWORD t0 = GetTickCount();
    CHECK(post_msg(2, true));
    CHECK(settle(pending_count, 0));
    CHECK(GetTickCount() - t0 + TICK_MS >= (DWORD)(MAX_SENDS * T_LINK));
    CHECK(settle(pool_free_count, TEST_POOL));

    CHECK(post_msg(3, true));
    Sleep(T_LINK / 2);
    SOCKET p = join(2, s_remote, 2);
    CHECK(got_msg(p, 3));
    closesocket(p);
    stop();
}

// MQS_TEST_TS_DELAY_MS: poruka potvrdjena izmedju slanja i postavljanja roka ne dobija rok.
static void test_delay_switch()
{
    _putenv_s("MQS_TEST_TS_DELAY_MS", "400");
    start(1, T_LINK, 0);
    _putenv_s("MQS_TEST_TS_DELAY_MS", "");
    SOCKET p = join(2, s_remote, 2);
    CHECK(wait_up(true));
    CHECK(post_msg(1, true));
    CHECK(got_msg(p, 1));
    CHECK(pending_next_deadline() == 0);       // TS jos ceka
    PendingKey key = { SENDER_CONN, 10, 1 };
    CHECK(pending_remove(&key));
    Sleep(600);
    CHECK(pending_count() == 0 && pending_next_deadline() == 0);
    CHECK(net_wait_readable(p, T_LINK + QUIET_MS) == 0);
    CHECK(settle(pool_free_count, TEST_POOL));
    closesocket(p);
    stop();
}

void test_link()
{
    CHECK(net_init());
    test_hello();
    test_reject();
    test_port_taken();
    test_connecting_side();
    test_frames();
    test_retries();
    test_no_link();
    test_delay_switch();
    test_shutdown();
    net_cleanup();
}
