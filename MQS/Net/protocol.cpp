// protocol.cpp - okviri izmedju procesa i servisa i izmedju dva servisa.
#include "protocol.h"
#include "net.h"
#include "buffer_pool.h"
#include <stdlib.h>
#include <string.h>

// ---------------------------------------------------------------- osnova

uint32_t frame_max_length(uint32_t type)
{
    switch (type) {
    case F_SUBSCRIBE: case F_GET_DEAD: case F_RESEND: case F_CONFIRM:
    case F_RESULT: case F_NOTIFY: case F_ACK:
        return 64;
    case F_SEND:         return sizeof(BodySend) + MAX_MESSAGE_SIZE;
    case F_DELIVER:      return sizeof(BodyDeliver) + MAX_MESSAGE_SIZE;
    case F_MSG:          return sizeof(BodyMsg) + MAX_MESSAGE_SIZE;
    case F_HELLO:        return sizeof(BodyHello) + 4 * MAX_HELLO_QUEUES;
    case F_DEAD_LETTERS: return sizeof(BodyDeadPart) + DEAD_PART_SIZE * (MAX_MESSAGE_SIZE + 8);
    }
    return 0;
}

bool frame_send(SOCKET s, uint32_t type, const void* body, uint32_t bodyLen,
                const void* data, uint32_t dataLen)
{
    uint32_t max = frame_max_length(type);
    uint64_t len = (uint64_t)bodyLen + dataLen;
    if (max == 0 || len > max)
        return false;                          // okvir koji bi primalac odbio se ne salje

    char   stackBuf[2048];                     // vecina okvira staje, pa nema malloc-a
    size_t total = sizeof(FrameHeader) + (size_t)len;
    char*  buf = stackBuf;
    if (total > sizeof(stackBuf)) {
        buf = (char*)malloc(total);
        if (buf == NULL)
            return false;
    }

    FrameHeader h;
    h.type = htonl(type);
    h.length = htonl((uint32_t)len);
    memcpy(buf, &h, sizeof(h));
    if (bodyLen > 0) memcpy(buf + sizeof(h), body, bodyLen);
    if (dataLen > 0) memcpy(buf + sizeof(h) + bodyLen, data, dataLen);

    bool ok = net_send_all(s, buf, (int)total);
    if (buf != stackBuf)
        free(buf);
    return ok;
}

bool frame_read_header(SOCKET s, FrameHeader* h)
{
    FrameHeader raw;
    if (!net_recv_all(s, &raw, sizeof(raw)))
        return false;
    h->type = ntohl(raw.type);
    h->length = ntohl(raw.length);

    uint32_t max = frame_max_length(h->type);
    return max != 0 && h->length <= max;
}

// Cita telo fiksne velicine; DUZINA mora tacno da se poklapa.
static bool read_fixed(SOCKET s, uint32_t len, void* body, size_t size)
{
    return len == size && net_recv_all(s, body, (int)size);
}

// Baca n bajtova sa soketa da tok ostane sinhronizovan.
static bool discard(SOCKET s, uint32_t n)
{
    char tmp[256];
    while (n > 0) {
        uint32_t chunk = (n < sizeof(tmp)) ? n : (uint32_t)sizeof(tmp);
        if (!net_recv_all(s, tmp, (int)chunk))
            return false;
        n -= chunk;
    }
    return true;
}

// Cita sadrzaj od size bajtova u blok iz pool-a. Nema slobodnog bloka: sadrzaj se
// baca, *block = NULL, a rezultat je true.
static bool read_content(SOCKET s, uint32_t size, MsgBlock** block)
{
    MsgBlock* b = pool_acquire();
    if (b == NULL) {
        *block = NULL;
        return discard(s, size);
    }
    if (size > 0 && !net_recv_all(s, b->data, (int)size)) {
        block_release(b);
        return false;
    }
    b->size = (int)size;
    *block = b;
    return true;
}

// ---------------------------------------------------------------- proces -> servis

bool proto_send_subscribe(SOCKET s, int queueId)
{
    BodySubscribe b = { (uint32_t)queueId };
    pack_subscribe(&b);
    return frame_send(s, F_SUBSCRIBE, &b, sizeof(b), NULL, 0);
}

bool proto_send_send(SOCKET s, int queueId, int messageId, bool needAck, const void* data, int size)
{
    if (size < 0 || size > MAX_MESSAGE_SIZE)
        return false;
    BodySend b = { (uint32_t)queueId, (uint32_t)messageId, (uint8_t)(needAck ? 1 : 0), (uint32_t)size };
    pack_send(&b);
    return frame_send(s, F_SEND, &b, sizeof(b), data, (uint32_t)size);
}

bool proto_send_get_dead(SOCKET s, int queueId)
{
    BodyGetDead b = { (uint32_t)queueId };
    pack_get_dead(&b);
    return frame_send(s, F_GET_DEAD, &b, sizeof(b), NULL, 0);
}

bool proto_send_resend(SOCKET s, int queueId, int messageId)
{
    BodyResend b = { (uint32_t)queueId, (uint32_t)messageId };
    pack_resend(&b);
    return frame_send(s, F_RESEND, &b, sizeof(b), NULL, 0);
}

bool proto_send_confirm(SOCKET s, int queueId, int messageId)
{
    BodyConfirm b = { (uint32_t)queueId, (uint32_t)messageId };
    pack_confirm(&b);
    return frame_send(s, F_CONFIRM, &b, sizeof(b), NULL, 0);
}

bool proto_read_subscribe(SOCKET s, uint32_t len, int* queueId)
{
    BodySubscribe b;
    if (!read_fixed(s, len, &b, sizeof(b)))
        return false;
    unpack_subscribe(&b);
    *queueId = (int)b.queueId;
    return true;
}

bool proto_read_send(SOCKET s, uint32_t len, int* queueId, int* messageId, bool* needAck, MsgBlock** block)
{
    BodySend b;
    if (len < sizeof(b) || !net_recv_all(s, &b, sizeof(b)))
        return false;
    unpack_send(&b);
    if (b.size > MAX_MESSAGE_SIZE || len != sizeof(b) + b.size)    // polje size mora da se slaze sa DUZINOM
        return false;

    *queueId = (int)b.queueId;
    *messageId = (int)b.messageId;
    *needAck = (b.needAck != 0);
    return read_content(s, b.size, block);
}

bool proto_read_get_dead(SOCKET s, uint32_t len, int* queueId)
{
    BodyGetDead b;
    if (!read_fixed(s, len, &b, sizeof(b)))
        return false;
    unpack_get_dead(&b);
    *queueId = (int)b.queueId;
    return true;
}

bool proto_read_resend(SOCKET s, uint32_t len, int* queueId, int* messageId)
{
    BodyResend b;
    if (!read_fixed(s, len, &b, sizeof(b)))
        return false;
    unpack_resend(&b);
    *queueId = (int)b.queueId;
    *messageId = (int)b.messageId;
    return true;
}

bool proto_read_confirm(SOCKET s, uint32_t len, int* queueId, int* messageId)
{
    BodyConfirm b;
    if (!read_fixed(s, len, &b, sizeof(b)))
        return false;
    unpack_confirm(&b);
    *queueId = (int)b.queueId;
    *messageId = (int)b.messageId;
    return true;
}

// ---------------------------------------------------------------- servis -> proces

bool proto_send_result(SOCKET s, int reqType, int queueId, int messageId, int code)
{
    BodyResult b = { (uint32_t)reqType, (uint32_t)queueId, (uint32_t)messageId, (uint32_t)code };
    pack_result(&b);
    return frame_send(s, F_RESULT, &b, sizeof(b), NULL, 0);
}

bool proto_send_notify(SOCKET s, int queueId, int messageId, int status)
{
    BodyNotify b = { (uint32_t)queueId, (uint32_t)messageId, (uint32_t)status };
    pack_notify(&b);
    return frame_send(s, F_NOTIFY, &b, sizeof(b), NULL, 0);
}

bool proto_send_deliver(SOCKET s, int queueId, int messageId, const void* data, int size)
{
    if (size < 0 || size > MAX_MESSAGE_SIZE)
        return false;
    BodyDeliver b = { (uint32_t)queueId, (uint32_t)messageId, (uint32_t)size };
    pack_deliver(&b);
    return frame_send(s, F_DELIVER, &b, sizeof(b), data, (uint32_t)size);
}

bool proto_read_result(SOCKET s, uint32_t len, int* reqType, int* queueId, int* messageId, int* code)
{
    BodyResult b;
    if (!read_fixed(s, len, &b, sizeof(b)))
        return false;
    unpack_result(&b);
    *reqType = (int)b.reqType;
    *queueId = (int)b.queueId;
    *messageId = (int)b.messageId;
    *code = (int)b.code;
    return true;
}

bool proto_read_notify(SOCKET s, uint32_t len, int* queueId, int* messageId, int* status)
{
    BodyNotify b;
    if (!read_fixed(s, len, &b, sizeof(b)))
        return false;
    unpack_notify(&b);
    *queueId = (int)b.queueId;
    *messageId = (int)b.messageId;
    *status = (int)b.status;
    return true;
}

bool proto_read_deliver(SOCKET s, uint32_t len, int* queueId, int* messageId, void* buf, int bufSize, int* size)
{
    BodyDeliver b;
    if (len < sizeof(b) || !net_recv_all(s, &b, sizeof(b)))
        return false;
    unpack_deliver(&b);
    if (b.size > MAX_MESSAGE_SIZE || len != sizeof(b) + b.size || (int)b.size > bufSize)
        return false;
    if (b.size > 0 && !net_recv_all(s, buf, (int)b.size))
        return false;

    *queueId = (int)b.queueId;
    *messageId = (int)b.messageId;
    *size = (int)b.size;
    return true;
}

bool proto_build_dead_part(int queueId, const DeadItem* items, int count, bool last,
                           char** body, uint32_t* bodyLen)
{
    if (count < 0 || count > DEAD_PART_SIZE)
        return false;

    size_t total = sizeof(BodyDeadPart);
    for (int i = 0; i < count; ++i) {
        const MsgBlock* blk = items[i].block;
        if (blk == NULL || blk->size < 0 || blk->size > MAX_MESSAGE_SIZE)
            return false;
        total += 8 + (size_t)blk->size;
    }

    char* buf = (char*)malloc(total);
    if (buf == NULL)
        return false;

    BodyDeadPart h = { (uint32_t)queueId, (uint32_t)count, (uint32_t)(last ? 1 : 0) };
    pack_dead_part(&h);
    memcpy(buf, &h, sizeof(h));

    char* p = buf + sizeof(h);
    for (int i = 0; i < count; ++i) {
        uint32_t id = htonl((uint32_t)items[i].messageId);
        uint32_t sz = htonl((uint32_t)items[i].block->size);
        memcpy(p, &id, 4);
        memcpy(p + 4, &sz, 4);
        memcpy(p + 8, items[i].block->data, (size_t)items[i].block->size);
        p += 8 + items[i].block->size;
    }

    *body = buf;
    *bodyLen = (uint32_t)total;
    return true;
}

bool proto_send_dead_part(SOCKET s, int queueId, const DeadItem* items, int count, bool last)
{
    char* body;
    uint32_t bodyLen;
    if (!proto_build_dead_part(queueId, items, count, last, &body, &bodyLen))
        return false;
    bool ok = frame_send(s, F_DEAD_LETTERS, body, bodyLen, NULL, 0);
    free(body);
    return ok;
}

static bool parse_dead_part(char* raw, uint32_t len, DeadPart* out)
{
    BodyDeadPart h;
    memcpy(&h, raw, sizeof(h));
    unpack_dead_part(&h);
    if (h.count > DEAD_PART_SIZE)
        return false;

    uint32_t pos = sizeof(h);
    for (uint32_t i = 0; i < h.count; ++i) {
        if (len - pos < 8)
            return false;
        uint32_t id, sz;
        memcpy(&id, raw + pos, 4);
        memcpy(&sz, raw + pos + 4, 4);
        id = ntohl(id);
        sz = ntohl(sz);
        pos += 8;
        if (sz > MAX_MESSAGE_SIZE || len - pos < sz)
            return false;
        out->items[i].messageId = (int)id;
        out->items[i].size = (int)sz;
        out->items[i].data = raw + pos;
        pos += sz;
    }
    if (pos != len)                            // nista ne sme da ostane viska
        return false;

    out->queueId = (int)h.queueId;
    out->last = (h.last != 0);
    out->count = (int)h.count;
    return true;
}

bool proto_read_dead_part(SOCKET s, uint32_t len, DeadPart* out)
{
    out->raw = NULL;
    out->count = 0;
    if (len < sizeof(BodyDeadPart))
        return false;

    char* raw = (char*)malloc(len);
    if (raw == NULL)
        return false;
    if (!net_recv_all(s, raw, (int)len) || !parse_dead_part(raw, len, out)) {
        free(raw);
        out->count = 0;
        return false;
    }
    out->raw = raw;
    return true;
}

void proto_free_dead_part(DeadPart* p)
{
    free(p->raw);
    p->raw = NULL;
    p->count = 0;
}

// ---------------------------------------------------------------- servis <-> servis

bool proto_send_hello(SOCKET s, int serviceId, const int* queueIds, int count)
{
    if (count < 0 || count > MAX_HELLO_QUEUES)
        return false;

    char buf[sizeof(BodyHello) + 4 * MAX_HELLO_QUEUES];
    BodyHello h = { (uint32_t)serviceId, (uint32_t)count };
    pack_hello(&h);
    memcpy(buf, &h, sizeof(h));
    for (int i = 0; i < count; ++i) {
        uint32_t v = htonl((uint32_t)queueIds[i]);
        memcpy(buf + sizeof(h) + 4 * (size_t)i, &v, 4);
    }
    return frame_send(s, F_HELLO, buf, (uint32_t)(sizeof(h) + 4 * (size_t)count), NULL, 0);
}

bool proto_read_hello(SOCKET s, uint32_t len, int* peerServiceId, int* queueIds, int maxCount, int* count)
{
    BodyHello h;
    if (len < sizeof(h) || !net_recv_all(s, &h, sizeof(h)))
        return false;
    unpack_hello(&h);
    if (h.count > MAX_HELLO_QUEUES || (int)h.count > maxCount || len != sizeof(h) + 4 * h.count)
        return false;

    uint32_t ids[MAX_HELLO_QUEUES];
    if (h.count > 0 && !net_recv_all(s, ids, (int)(4 * h.count)))
        return false;
    for (uint32_t i = 0; i < h.count; ++i)
        queueIds[i] = (int)ntohl(ids[i]);

    *peerServiceId = (int)h.serviceId;
    *count = (int)h.count;
    return true;
}

bool proto_send_msg(SOCKET s, const OutFrame* f)
{
    if (f == NULL || f->block == NULL || f->block->size < 0 || f->block->size > MAX_MESSAGE_SIZE)
        return false;
    BodyMsg b = { (uint32_t)f->queueId, (uint32_t)f->messageId, (uint32_t)f->senderServiceId,
                  (uint32_t)f->senderConnId, (uint8_t)(f->needAck ? 1 : 0), (uint32_t)f->block->size };
    pack_msg(&b);
    return frame_send(s, F_MSG, &b, sizeof(b), f->block->data, (uint32_t)f->block->size);
}

bool proto_read_msg(SOCKET s, uint32_t len, InMsg* out)
{
    BodyMsg b;
    if (len < sizeof(b) || !net_recv_all(s, &b, sizeof(b)))
        return false;
    unpack_msg(&b);
    if (b.size > MAX_MESSAGE_SIZE || len != sizeof(b) + b.size)
        return false;

    out->queueId = (int)b.queueId;
    out->messageId = (int)b.messageId;
    out->senderServiceId = (int)b.senderServiceId;
    out->senderConnId = (int)b.senderConnId;
    out->needAck = (b.needAck != 0);
    return read_content(s, b.size, &out->block);
}

bool proto_send_ack(SOCKET s, int queueId, int messageId, int senderConnId)
{
    BodyAck b = { (uint32_t)queueId, (uint32_t)messageId, (uint32_t)senderConnId };
    pack_ack(&b);
    return frame_send(s, F_ACK, &b, sizeof(b), NULL, 0);
}

bool proto_read_ack(SOCKET s, uint32_t len, int* queueId, int* messageId, int* senderConnId)
{
    BodyAck b;
    if (!read_fixed(s, len, &b, sizeof(b)))
        return false;
    unpack_ack(&b);
    *queueId = (int)b.queueId;
    *messageId = (int)b.messageId;
    *senderConnId = (int)b.senderConnId;
    return true;
}
