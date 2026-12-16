// test_net.cpp - testovi za mrezni sloj i okvire, preko loopback para soketa.
#include <stdlib.h>
#include <string.h>
#include "common.h"
#include "net.h"
#include "protocol.h"
#include "buffer_pool.h"
#include "test_util.h"

// sender salje, receiver prima; oba su povezana preko 127.0.0.1.
static bool make_pair(SOCKET* sender, SOCKET* receiver)
{
    SOCKET listener = net_listen("127.0.0.1", 0, 1);
    if (listener == INVALID_SOCKET)
        return false;
    int port = net_local_port(listener);
    *sender = net_connect("127.0.0.1", port);
    *receiver = accept(listener, NULL, NULL);
    closesocket(listener);
    return port > 0 && *sender != INVALID_SOCKET && *receiver != INVALID_SOCKET;
}

static void close_pair(SOCKET a, SOCKET b)
{
    closesocket(a);
    closesocket(b);
}

static void fill(char* p, int n, int seed)
{
    for (int i = 0; i < n; ++i)
        p[i] = (char)(seed + i * 7);
}

static bool send_raw_header(SOCKET s, uint32_t type, uint32_t length)
{
    FrameHeader h;
    h.type = htonl(type);
    h.length = htonl(length);
    return net_send_all(s, &h, sizeof(h));
}

//  osnovne funkcije

static void test_net_basics()
{
    SOCKET a, b;
    CHECK(make_pair(&a, &b));

    char out[5000], in[5000];
    fill(out, sizeof(out), 3);
    CHECK(net_send_all(a, out, sizeof(out)));
    CHECK(net_recv_all(b, in, sizeof(in)));
    CHECK(memcmp(out, in, sizeof(out)) == 0);

    CHECK(net_send_all(a, out, 3));
    closesocket(a);                                 // veza se prekida posle 3 bajta
    CHECK(!net_recv_all(b, in, 10));                // ne sme da visi
    closesocket(b);

    CHECK(net_listen("nije adresa", 0, 1) == INVALID_SOCKET);
}

//  svi tipovi okvira

static void test_roundtrip_requests()
{
    SOCKET a, b;
    CHECK(make_pair(&a, &b));
    FrameHeader h;
    int q = 0, m = 0;

    CHECK(proto_send_subscribe(a, 7));
    CHECK(frame_read_header(b, &h) && h.type == F_SUBSCRIBE);
    CHECK(proto_read_subscribe(b, h.length, &q) && q == 7);

    // SEND: najveca poruka, sa negativnim messageId
    char data[MAX_MESSAGE_SIZE];
    fill(data, MAX_MESSAGE_SIZE, 5);
    bool needAck = false;
    MsgBlock* blk = NULL;
    CHECK(proto_send_send(a, 5, -9, true, data, MAX_MESSAGE_SIZE));
    CHECK(frame_read_header(b, &h) && h.type == F_SEND);
    CHECK(proto_read_send(b, h.length, &q, &m, &needAck, &blk));
    CHECK(q == 5 && m == -9 && needAck);
    CHECK(blk != NULL && blk->size == MAX_MESSAGE_SIZE && memcmp(blk->data, data, MAX_MESSAGE_SIZE) == 0);
    block_release(blk);

    // SEND: prazna poruka bez potvrde
    blk = NULL;
    CHECK(proto_send_send(a, 6, 1, false, NULL, 0));
    CHECK(frame_read_header(b, &h) && h.type == F_SEND);
    CHECK(proto_read_send(b, h.length, &q, &m, &needAck, &blk));
    CHECK(q == 6 && m == 1 && !needAck && blk != NULL && blk->size == 0);
    block_release(blk);

    CHECK(proto_send_get_dead(a, 12));
    CHECK(frame_read_header(b, &h) && h.type == F_GET_DEAD);
    CHECK(proto_read_get_dead(b, h.length, &q) && q == 12);

    CHECK(proto_send_resend(a, 12, 345));
    CHECK(frame_read_header(b, &h) && h.type == F_RESEND);
    CHECK(proto_read_resend(b, h.length, &q, &m) && q == 12 && m == 345);

    CHECK(proto_send_confirm(a, 13, 346));
    CHECK(frame_read_header(b, &h) && h.type == F_CONFIRM);
    CHECK(proto_read_confirm(b, h.length, &q, &m) && q == 13 && m == 346);

    close_pair(a, b);
}

static void test_roundtrip_replies()
{
    SOCKET a, b;
    CHECK(make_pair(&a, &b));
    FrameHeader h;
    int q = 0, m = 0, x = 0, y = 0;

    CHECK(proto_send_result(a, F_SEND, 5, 77, R_NO_BUFFER));
    CHECK(frame_read_header(b, &h) && h.type == F_RESULT);
    CHECK(proto_read_result(b, h.length, &x, &q, &m, &y));
    CHECK(x == F_SEND && q == 5 && m == 77 && y == R_NO_BUFFER);

    CHECK(proto_send_notify(a, 5, 77, N_FAILED));
    CHECK(frame_read_header(b, &h) && h.type == F_NOTIFY);
    CHECK(proto_read_notify(b, h.length, &q, &m, &x) && q == 5 && m == 77 && x == N_FAILED);

    char data[MAX_MESSAGE_SIZE], got[MAX_MESSAGE_SIZE];
    fill(data, 300, 11);
    int size = 0;
    CHECK(proto_send_deliver(a, 3, 44, data, 300));
    CHECK(frame_read_header(b, &h) && h.type == F_DELIVER);
    CHECK(proto_read_deliver(b, h.length, &q, &m, got, (int)sizeof(got), &size));
    CHECK(q == 3 && m == 44 && size == 300 && memcmp(got, data, 300) == 0);

    close_pair(a, b);
}

static void test_roundtrip_dead_letters()
{
    SOCKET a, b;
    CHECK(make_pair(&a, &b));
    FrameHeader h;
    DeadPart part;

    // tri poruke razlicitih velicina, poslednji deo
    int sizes[3] = { 0, 1, MAX_MESSAGE_SIZE };
    MsgBlock* blocks[3];
    DeadItem items[3];
    for (int i = 0; i < 3; ++i) {
        blocks[i] = pool_acquire();
        blocks[i]->size = sizes[i];
        fill(blocks[i]->data, sizes[i], 20 + i);
        items[i].messageId = 100 + i;
        items[i].block = blocks[i];
    }
    CHECK(proto_send_dead_part(a, 9, items, 3, true));
    CHECK(frame_read_header(b, &h) && h.type == F_DEAD_LETTERS);
    CHECK(proto_read_dead_part(b, h.length, &part));
    CHECK(part.queueId == 9 && part.last && part.count == 3);
    int ok = 1;
    for (int i = 0; i < part.count && i < 3; ++i)
        if (part.items[i].messageId != 100 + i || part.items[i].size != sizes[i] ||
            memcmp(part.items[i].data, blocks[i]->data, (size_t)sizes[i]) != 0)
            ok = 0;
    CHECK(ok);
    proto_free_dead_part(&part);
    for (int i = 0; i < 3; ++i)
        block_release(blocks[i]);

    // prazan spisak: jedan okvir sa brojem 0 i oznakom kraja
    CHECK(proto_send_dead_part(a, 9, NULL, 0, true));
    CHECK(frame_read_header(b, &h) && h.type == F_DEAD_LETTERS);
    CHECK(proto_read_dead_part(b, h.length, &part) && part.count == 0 && part.last);
    proto_free_dead_part(&part);

    // vise od DEAD_PART_SIZE poruka ne ide u jedan okvir
    DeadItem tooMany[DEAD_PART_SIZE + 1];
    memset(tooMany, 0, sizeof(tooMany));
    CHECK(!proto_send_dead_part(a, 9, tooMany, DEAD_PART_SIZE + 1, false));

    close_pair(a, b);
}

// Pun deo od 100 poruka od po 1.024 B (preko 100 KB) salje se iz posebne niti.
struct DeadSendArgs { SOCKET s; const DeadItem* items; int count; bool ok; };

static DWORD WINAPI dead_sender(LPVOID p)
{
    DeadSendArgs* a = (DeadSendArgs*)p;
    a->ok = proto_send_dead_part(a->s, 5, a->items, a->count, false);
    return 0;
}

static void test_dead_letters_full_part()
{
    SOCKET a, b;
    CHECK(make_pair(&a, &b));

    MsgBlock* blk = pool_acquire();
    blk->size = MAX_MESSAGE_SIZE;
    fill(blk->data, MAX_MESSAGE_SIZE, 42);
    DeadItem items[DEAD_PART_SIZE];
    for (int i = 0; i < DEAD_PART_SIZE; ++i) {
        items[i].messageId = i;
        items[i].block = blk;                       // isti blok, razliciti messageId
    }

    DeadSendArgs args = { a, items, DEAD_PART_SIZE, false };
    HANDLE th = CreateThread(NULL, 0, dead_sender, &args, 0, NULL);

    FrameHeader h;
    DeadPart part;
    CHECK(frame_read_header(b, &h) && h.type == F_DEAD_LETTERS);
    CHECK(h.length == frame_max_length(F_DEAD_LETTERS));
    CHECK(proto_read_dead_part(b, h.length, &part));
    CHECK(part.count == DEAD_PART_SIZE && !part.last && part.queueId == 5);
    int ok = 1;
    for (int i = 0; i < part.count; ++i)
        if (part.items[i].messageId != i || part.items[i].size != MAX_MESSAGE_SIZE ||
            memcmp(part.items[i].data, blk->data, MAX_MESSAGE_SIZE) != 0)
            ok = 0;
    CHECK(ok);
    proto_free_dead_part(&part);

    WaitForMultipleObjects(1, &th, TRUE, INFINITE);
    CloseHandle(th);
    CHECK(args.ok);

    block_release(blk);
    close_pair(a, b);
}

static void test_roundtrip_hello()
{
    SOCKET a, b;
    CHECK(make_pair(&a, &b));
    FrameHeader h;
    int peer = 0, count = 0;
    static int ids[MAX_HELLO_QUEUES], got[MAX_HELLO_QUEUES];

    for (int i = 0; i < MAX_HELLO_QUEUES; ++i)
        ids[i] = 1000 + i * 3;
    CHECK(proto_send_hello(a, 2, ids, MAX_HELLO_QUEUES));
    CHECK(frame_read_header(b, &h) && h.type == F_HELLO);
    CHECK(proto_read_hello(b, h.length, &peer, got, MAX_HELLO_QUEUES, &count));
    CHECK(peer == 2 && count == MAX_HELLO_QUEUES && memcmp(ids, got, sizeof(ids)) == 0);

    CHECK(proto_send_hello(a, 1, NULL, 0));         // servis bez redova
    CHECK(frame_read_header(b, &h) && h.type == F_HELLO);
    CHECK(proto_read_hello(b, h.length, &peer, got, MAX_HELLO_QUEUES, &count));
    CHECK(peer == 1 && count == 0);

    CHECK(!proto_send_hello(a, 1, ids, MAX_HELLO_QUEUES + 1));
    close_pair(a, b);
}

static void test_roundtrip_msg_ack()
{
    SOCKET a, b;
    CHECK(make_pair(&a, &b));
    FrameHeader h;

    MsgBlock* blk = pool_acquire();
    blk->size = 700;
    fill(blk->data, 700, 9);
    OutFrame f;
    memset(&f, 0, sizeof(f));
    f.type = OUT_MSG;
    f.queueId = 4;
    f.messageId = 77;
    f.senderServiceId = 2;
    f.senderConnId = 12;
    f.needAck = true;
    f.sendNo = 3;
    f.block = blk;
    CHECK(proto_send_msg(a, &f));

    InMsg in;
    memset(&in, 0, sizeof(in));
    CHECK(frame_read_header(b, &h) && h.type == F_MSG);
    CHECK(proto_read_msg(b, h.length, &in));
    CHECK(in.queueId == 4 && in.messageId == 77 && in.senderServiceId == 2 && in.senderConnId == 12 && in.needAck);
    CHECK(in.block != NULL && in.block->size == 700 && memcmp(in.block->data, blk->data, 700) == 0);
    block_release(in.block);

    f.needAck = false;                              // MSG bez potvrde
    CHECK(proto_send_msg(a, &f));
    CHECK(frame_read_header(b, &h) && h.type == F_MSG);
    CHECK(proto_read_msg(b, h.length, &in) && !in.needAck);
    block_release(in.block);
    block_release(blk);

    int q = 0, m = 0, c = 0;
    CHECK(proto_send_ack(a, 4, 77, 12));
    CHECK(frame_read_header(b, &h) && h.type == F_ACK);
    CHECK(proto_read_ack(b, h.length, &q, &m, &c) && q == 4 && m == 77 && c == 12);

    close_pair(a, b);
}

// Tacan izgled bajtova na vezi: celi brojevi su u mreznom redosledu (big-endian).
static void test_wire_format()
{
    SOCKET a, b;
    CHECK(make_pair(&a, &b));

    CHECK(proto_send_subscribe(a, 0x01020304));
    unsigned char raw1[12];
    const unsigned char expect1[12] = { 0, 0, 0, 1,   0, 0, 0, 4,   1, 2, 3, 4 };
    CHECK(net_recv_all(b, raw1, (int)sizeof(raw1)));
    CHECK(memcmp(raw1, expect1, sizeof(raw1)) == 0);

    CHECK(proto_send_send(a, 1, 0x0A0B0C0D, true, "xy", 2));
    unsigned char raw2[8 + 13 + 2];
    const unsigned char expect2[8 + 13 + 2] = {
        0, 0, 0, 2,   0, 0, 0, 15,                  // tip F_SEND, DUZINA 13 + 2
        0, 0, 0, 1,   0x0A, 0x0B, 0x0C, 0x0D,       // queueId, messageId
        1,                                          // needAck
        0, 0, 0, 2,                                 // messageSize
        'x', 'y' };                                 // sadrzaj
    CHECK(net_recv_all(b, raw2, (int)sizeof(raw2)));
    CHECK(memcmp(raw2, expect2, sizeof(raw2)) == 0);

    close_pair(a, b);
}

//  ogranicenja i greske

static void test_length_limits()
{
    SOCKET a, b;
    CHECK(make_pair(&a, &b));

    const uint32_t types[12] = { F_SUBSCRIBE, F_SEND, F_GET_DEAD, F_RESEND, F_CONFIRM, F_RESULT,
                                 F_DEAD_LETTERS, F_DELIVER, F_NOTIFY, F_HELLO, F_MSG, F_ACK };
    int okMax = 1, okOver = 1, okHasMax = 1;
    for (int i = 0; i < 12; ++i) {
        uint32_t max = frame_max_length(types[i]);
        FrameHeader h;
        if (max == 0) okHasMax = 0;
        send_raw_header(a, types[i], max);          // tacno na granici: prolazi
        if (!frame_read_header(b, &h) || h.type != types[i] || h.length != max) okMax = 0;
        send_raw_header(a, types[i], max + 1);      // 1 bajt preko granice: odbija se
        if (frame_read_header(b, &h)) okOver = 0;
    }
    CHECK(okHasMax);
    CHECK(okMax);
    CHECK(okOver);

    CHECK(frame_max_length(F_SEND) == sizeof(BodySend) + MAX_MESSAGE_SIZE);
    CHECK(frame_max_length(F_ACK) == 64);
    CHECK(frame_max_length(0) == 0);
    CHECK(frame_max_length(99) == 0);

    FrameHeader h;
    send_raw_header(a, 99, 0);                      // nepoznat tip
    CHECK(!frame_read_header(b, &h));
    send_raw_header(a, 0, 0);
    CHECK(!frame_read_header(b, &h));
    close_pair(a, b);
}

static void test_message_size_limit()
{
    SOCKET a, b;
    CHECK(make_pair(&a, &b));
    char data[MAX_MESSAGE_SIZE + 1];
    fill(data, sizeof(data), 1);

    // 1.024 B prolazi (vidi test_roundtrip_requests), 1.025 B se ne salje
    CHECK(!proto_send_send(a, 1, 1, true, data, MAX_MESSAGE_SIZE + 1));
    CHECK(!proto_send_deliver(a, 1, 1, data, MAX_MESSAGE_SIZE + 1));
    CHECK(!proto_send_send(a, 1, 1, true, data, -1));

    // nista nije poslato: sledeci okvir je prvi koji stize
    CHECK(proto_send_confirm(a, 8, 9));
    FrameHeader h;
    int q = 0, m = 0;
    CHECK(frame_read_header(b, &h) && h.type == F_CONFIRM);
    CHECK(proto_read_confirm(b, h.length, &q, &m) && q == 8 && m == 9);

    // 1.025 B u okviru koji je neko drugi napravio: zaglavlje se odbija
    CHECK(send_raw_header(a, F_SEND, (uint32_t)sizeof(BodySend) + MAX_MESSAGE_SIZE + 1));
    CHECK(!frame_read_header(b, &h));
    close_pair(a, b);
}

static void test_inconsistent_frames()
{
    SOCKET a, b;
    FrameHeader h;
    char data[64];
    fill(data, sizeof(data), 2);
    int q, m;
    bool needAck;
    MsgBlock* blk = NULL;

    // polje size kaze 10, a u okviru ima 20 bajtova sadrzaja
    CHECK(make_pair(&a, &b));
    BodySend bs = { 1, 1, 1, 10 };
    pack_send(&bs);
    CHECK(frame_send(a, F_SEND, &bs, sizeof(bs), data, 20));
    CHECK(frame_read_header(b, &h));
    CHECK(!proto_read_send(b, h.length, &q, &m, &needAck, &blk));
    close_pair(a, b);

    // MSG sa size = 2000 (vise od MAX_MESSAGE_SIZE), bez sadrzaja
    CHECK(make_pair(&a, &b));
    BodyMsg bm = { 1, 1, 1, 1, 1, 2000 };
    pack_msg(&bm);
    CHECK(frame_send(a, F_MSG, &bm, sizeof(bm), NULL, 0));
    CHECK(frame_read_header(b, &h));
    InMsg in;
    CHECK(!proto_read_msg(b, h.length, &in));
    close_pair(a, b);

    // DELIVER veci od bafera primaoca
    CHECK(make_pair(&a, &b));
    CHECK(proto_send_deliver(a, 1, 1, data, 64));
    CHECK(frame_read_header(b, &h));
    char tiny[10];
    int size;
    CHECK(!proto_read_deliver(b, h.length, &q, &m, tiny, (int)sizeof(tiny), &size));
    close_pair(a, b);

    // HELLO sa vise redova nego sto primalac moze da primi
    CHECK(make_pair(&a, &b));
    int ids[5] = { 1, 2, 3, 4, 5 };
    int got[4], peer, count;
    CHECK(proto_send_hello(a, 1, ids, 5));
    CHECK(frame_read_header(b, &h));
    CHECK(!proto_read_hello(b, h.length, &peer, got, 4, &count));
    close_pair(a, b);

    // telo kraceg ili duzeg od propisanog za fiksne okvire
    CHECK(make_pair(&a, &b));
    CHECK(frame_send(a, F_CONFIRM, data, 3, NULL, 0));
    CHECK(frame_read_header(b, &h));
    CHECK(!proto_read_confirm(b, h.length, &q, &m));
    close_pair(a, b);

    // DEAD_LETTERS: broj poruka kaze 2, a u okviru nema nijedne
    CHECK(make_pair(&a, &b));
    BodyDeadPart bd = { 1, 2, 1 };
    pack_dead_part(&bd);
    CHECK(frame_send(a, F_DEAD_LETTERS, &bd, sizeof(bd), NULL, 0));
    CHECK(frame_read_header(b, &h));
    DeadPart part;
    CHECK(!proto_read_dead_part(b, h.length, &part));
    CHECK(part.raw == NULL);
    close_pair(a, b);
}

//  tok bajtova

// Okvir stize bajt po bajt; citanje ga mora sastaviti.
struct TrickleArgs { SOCKET s; const char* data; int len; };

static DWORD WINAPI trickle_sender(LPVOID p)
{
    TrickleArgs* t = (TrickleArgs*)p;
    for (int i = 0; i < t->len; ++i) {
        net_send_all(t->s, t->data + i, 1);
        if (i % 128 == 0)
            Sleep(1);
    }
    return 0;
}

static void test_byte_by_byte()
{
    // Prvo uhvatimo tacne bajtove okvira preko jednog para soketa...
    SOCKET a1, b1, a2, b2;
    CHECK(make_pair(&a1, &b1));
    CHECK(make_pair(&a2, &b2));
    char data[MAX_MESSAGE_SIZE];
    fill(data, MAX_MESSAGE_SIZE, 17);
    CHECK(proto_send_send(a1, 21, 22, true, data, MAX_MESSAGE_SIZE));
    char raw[sizeof(FrameHeader) + sizeof(BodySend) + MAX_MESSAGE_SIZE];
    CHECK(net_recv_all(b1, raw, (int)sizeof(raw)));

    // ...pa ih drugom paru saljemo po jedan.
    TrickleArgs args = { a2, raw, (int)sizeof(raw) };
    HANDLE th = CreateThread(NULL, 0, trickle_sender, &args, 0, NULL);

    FrameHeader h;
    int q = 0, m = 0;
    bool needAck = false;
    MsgBlock* blk = NULL;
    CHECK(frame_read_header(b2, &h) && h.type == F_SEND);
    CHECK(proto_read_send(b2, h.length, &q, &m, &needAck, &blk));
    CHECK(q == 21 && m == 22 && needAck && blk != NULL);
    CHECK(blk != NULL && blk->size == MAX_MESSAGE_SIZE && memcmp(blk->data, data, MAX_MESSAGE_SIZE) == 0);
    block_release(blk);

    WaitForMultipleObjects(1, &th, TRUE, INFINITE);
    CloseHandle(th);
    close_pair(a1, b1);
    close_pair(a2, b2);
}

static void test_disconnect_mid_frame()
{
    SOCKET a, b;
    FrameHeader h;
    int q, m;
    bool needAck;
    MsgBlock* blk = NULL;
    char data[16];
    fill(data, sizeof(data), 4);

    // zaglavlje je stiglo, ali od tela samo 5 bajtova
    CHECK(make_pair(&a, &b));
    CHECK(send_raw_header(a, F_SEND, (uint32_t)sizeof(BodySend) + 10));
    CHECK(net_send_all(a, data, 5));
    closesocket(a);
    CHECK(frame_read_header(b, &h));
    CHECK(!proto_read_send(b, h.length, &q, &m, &needAck, &blk));
    closesocket(b);

    // stiglo je samo pola zaglavlja
    CHECK(make_pair(&a, &b));
    CHECK(net_send_all(a, data, 4));
    closesocket(a);
    CHECK(!frame_read_header(b, &h));
    closesocket(b);

    // veza je zatvorena pre svakog okvira
    CHECK(make_pair(&a, &b));
    closesocket(a);
    CHECK(!frame_read_header(b, &h));
    closesocket(b);
}

// Nema slobodnog bloka: sadrzaj se baca, ali tok ostaje ispravan.
static void test_pool_exhausted()
{
    SOCKET a, b;
    CHECK(make_pair(&a, &b));
    int n = pool_free_count();
    MsgBlock** taken = (MsgBlock**)malloc(sizeof(MsgBlock*) * (size_t)n);
    for (int i = 0; i < n; ++i)
        taken[i] = pool_acquire();
    CHECK(pool_free_count() == 0);

    char data[500];
    fill(data, sizeof(data), 8);
    CHECK(proto_send_send(a, 1, 2, true, data, 500));
    CHECK(proto_send_confirm(a, 3, 4));

    FrameHeader h;
    int q = 0, m = 0;
    bool needAck = false;
    MsgBlock* blk = (MsgBlock*)1;
    CHECK(frame_read_header(b, &h) && h.type == F_SEND);
    CHECK(proto_read_send(b, h.length, &q, &m, &needAck, &blk));
    CHECK(q == 1 && m == 2 && needAck && blk == NULL);
    CHECK(frame_read_header(b, &h) && h.type == F_CONFIRM);          // sledeci okvir je ceo
    CHECK(proto_read_confirm(b, h.length, &q, &m) && q == 3 && m == 4);

    for (int i = 0; i < n; ++i)
        block_release(taken[i]);
    free(taken);
    close_pair(a, b);
}
static void test_wait_readable()
{
    SOCKET a = INVALID_SOCKET, b = INVALID_SOCKET;
    CHECK(make_pair(&a, &b));

    // Nista ne stize: vraca se posle isteka vremena, ne blokira.
    DWORD t0 = GetTickCount();
    CHECK(net_wait_readable(b, 150) == 0);
    DWORD took = GetTickCount() - t0;
    CHECK(took >= 100 && took < 1500);

    // Stigao je bajt: spremno je odmah.
    char byte = 'x';
    CHECK(net_send_all(a, &byte, 1));
    t0 = GetTickCount();
    CHECK(net_wait_readable(b, 5000) == 1);
    CHECK(GetTickCount() - t0 < 1000);
    char got = 0;
    CHECK(net_recv_all(b, &got, 1) && got == 'x');
    CHECK(net_wait_readable(b, 20) == 0);

    // Druga strana zatvara vezu: i to je spremno, jer recv vraca 0.
    closesocket(a);
    CHECK(net_wait_readable(b, 5000) == 1);
    char none = 0;
    CHECK(!net_recv_all(b, &none, 1));
    closesocket(b);
}

void test_net()
{
    CHECK(net_init());
    CHECK(pool_init(16));

    test_net_basics();
    test_wait_readable();
    test_roundtrip_requests();
    test_roundtrip_replies();
    test_roundtrip_dead_letters();
    test_dead_letters_full_part();
    test_roundtrip_hello();
    test_roundtrip_msg_ack();
    test_wire_format();
    test_length_limits();
    test_message_size_limit();
    test_inconsistent_frames();
    test_byte_by_byte();
    test_disconnect_mid_frame();
    test_pool_exhausted();

    CHECK(pool_free_count() == 16);                 // nijedan blok nije ostao zauzet
    pool_destroy();
    net_cleanup();
}
