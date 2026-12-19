// td.cpp - nit TD: skida zahteve iz RQ i obradjuje ih jedan po jedan.
//
// Samo TD menja pretplate i upisuje poruke lokalnih procesa, pa izmedju provere duplikata i
// upisa nema trke sa drugim zahtevima. TD nista ne salje sam: odgovore, obavestenja i
// isporuke zadaje radnicima, a okvire za drugi servis upisuje u PO za TS. Nijedna funkcija se ne
// zove pod tudjom kriticnom sekcijom.
#include "td.h"
#include "buffer_pool.h"
#include "clients.h"
#include "dlq.h"
#include "link.h"
#include "pending.h"
#include "protocol.h"
#include "queues.h"
#include "remote_queues.h"
#include "ring_buffer.h"
#include "workers.h"

static HANDLE s_thread = NULL;

//  poslovi za radnike

static void reply(const Request& r, int code)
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

static void notify(int connId, int queueId, int messageId, int status)
{
    Job j = {};
    j.kind = JOB_NOTIFY;
    j.connId = connId;
    j.queueId = queueId;
    j.messageId = messageId;
    j.code = status;
    job_post(j);
}

static void deliver_next(int queueId)
{
    Job j = {};
    j.kind = JOB_DELIVER;
    j.queueId = queueId;
    job_post(j);
}

//  okviri za drugi servis

// Prvo slanje poruke ka udaljenom redu. TS dobija svoju referencu na blok; ako PO vise ne
// prima okvire (gasenje), ona se odmah oslobadja. Rok postavlja TS posle slanja.
static void post_msg(const Request& r, MsgBlock* block, bool needAck)
{
    OutFrame f = {};
    f.type = OUT_MSG;
    f.queueId = r.queueId;
    f.messageId = r.messageId;
    f.senderServiceId = g_cfg.serviceId;
    f.senderConnId = r.connId;
    f.needAck = needAck;
    f.sendNo = 1;
    f.block = block;
    block_addref(block);
    if (!ring_push(g_po, &f))
        block_release(block);
}

static void post_ack(int queueId, const QItem& it)
{
    OutFrame f = {};
    f.type = OUT_ACK;
    f.queueId = queueId;
    f.messageId = it.messageId;
    f.senderConnId = it.senderConnId;
    ring_push(g_po, &f);
}

//  zahtevi

static void on_subscribe(const Request& r)
{
    LocalQueue* q = queue_find(r.queueId);
    if (q == NULL) {
        reply(r, R_UNKNOWN_QUEUE);
        return;
    }
    if (!queue_subscribe(q, r.connId)) {
        reply(r, R_ALREADY_SUBSCRIBED);
        return;
    }
    clients_set_subscription(r.connId, r.queueId);
    reply(r, R_OK);
    if (queue_has_waiting(q))
        deliver_next(r.queueId);
}

// Upisuje poruku u lokalni red, a poruku sa potvrdom i u Pending. Pending ide prvi, bez roka,
// pa nedostatak memorije ne moze da ostavi u redu poruku koju niko ne prati. Kad red poruku
// nije upisao jer je vec ima, keepWaiting kaze da li se ona i dalje prati (Resend) ili ne.
static EnqueueResult store_local(LocalQueue* q, const Request& r, MsgBlock* block, bool needAck, bool keepWaiting)
{
    PendingKey key = { r.connId, r.queueId, r.messageId };
    if (needAck && !pending_add(&key, block, true))
        return ENQ_NO_MEMORY;

    QItem it = { g_cfg.serviceId, r.connId, r.messageId, needAck, block };
    EnqueueResult res = queue_enqueue(q, &it);
    if (needAck) {
        if (res == ENQ_ADDED || (res == ENQ_DUPLICATE_WAITING && keepWaiting))
            pending_arm(&key, 1);
        else
            pending_remove(&key);
    }
    return res;
}

static int send_local(LocalQueue* q, const Request& r)
{
    PendingKey key = { r.connId, r.queueId, r.messageId };
    if (r.needAck && (pending_has(&key) || dlq_has(r.queueId, r.connId, r.messageId)))
        return R_DUPLICATE;

    switch (store_local(q, r, r.block, r.needAck, false)) {
    case ENQ_ADDED:     return R_OK;
    case ENQ_NO_MEMORY: return R_NO_BUFFER;
    default:            return R_DUPLICATE;
    }
}

// Poruka sa potvrdom se prihvata i dok veze nema, jer se slanje ponavlja; bez potvrde bi
// bila izgubljena, pa posiljalac odmah dobija gresku.
static int send_remote(const Request& r)
{
    if (!remote_has(r.queueId))
        return R_UNKNOWN_QUEUE;
    if (!r.needAck) {
        if (!link_is_up())
            return R_LINK_DOWN;
    } else {
        PendingKey key = { r.connId, r.queueId, r.messageId };
        if (pending_has(&key) || dlq_has(r.queueId, r.connId, r.messageId))
            return R_DUPLICATE;
        if (!pending_add(&key, r.block, false))
            return R_NO_BUFFER;
    }
    post_msg(r, r.block, r.needAck);
    return R_OK;
}

static void on_send(const Request& r)
{
    LocalQueue* q = queue_find(r.queueId);
    int code = q != NULL ? send_local(q, r) : send_remote(r);
    block_release(r.block);                  // red, Pending i PO imaju svoje reference
    reply(r, code);
    if (q != NULL && code == R_OK)
        deliver_next(r.queueId);
}

static void on_confirm(const Request& r)
{
    LocalQueue* q = queue_find(r.queueId);
    QItem it = {};
    if (!queue_confirm(q, r.connId, r.messageId, &it))
        return;                              // zakasnela ili nevazeca potvrda

    if (it.needAck && it.senderServiceId != g_cfg.serviceId) {
        post_ack(r.queueId, it);             // posiljaoca obavestava njegov servis
    } else if (it.needAck) {
        PendingKey key = { it.senderConnId, r.queueId, it.messageId };
        if (pending_remove(&key))
            notify(it.senderConnId, r.queueId, it.messageId, N_DELIVERED);
        else
            dlq_remove(r.queueId, it.senderConnId, it.messageId);    // FAILED je vec javljen
    }
    block_release(it.block);
    if (queue_has_waiting(q))
        deliver_next(r.queueId);
}

static void on_get_dead(const Request& r)
{
    if (queue_find(r.queueId) == NULL && !remote_has(r.queueId)) {
        reply(r, R_UNKNOWN_QUEUE);
        return;
    }
    DeadSnapshot* snap = dlq_snapshot(r.queueId, r.connId);
    if (snap == NULL) {
        reply(r, R_NO_BUFFER);
        return;
    }
    Job j = {};
    j.kind = JOB_DEAD;
    j.connId = r.connId;
    j.queueId = r.queueId;
    j.dead = snap;                           // vlasnistvo prelazi na radnika
    job_post(j);
}

// Resend ka udaljenom redu: novi ciklus od prvog slanja, kao za novu poruku sa potvrdom.
static int resend_remote(const Request& r, MsgBlock* block)
{
    PendingKey key = { r.connId, r.queueId, r.messageId };
    if (!pending_add(&key, block, false)) {
        dlq_add(r.queueId, r.connId, r.messageId, block);    // ostaje dostupna za novi pokusaj
        return R_NO_BUFFER;
    }
    post_msg(r, block, true);
    return R_OK;
}

static void on_resend(const Request& r)
{
    LocalQueue* q = queue_find(r.queueId);
    if (q == NULL && !remote_has(r.queueId)) {
        reply(r, R_UNKNOWN_QUEUE);
        return;
    }
    MsgBlock* block = NULL;
    if (!dlq_take(r.queueId, r.connId, r.messageId, &block)) {
        reply(r, R_NOT_FOUND);
        return;
    }
    if (q == NULL) {
        int code = resend_remote(r, block);
        block_release(block);
        reply(r, code);
        return;
    }

    // Poruka je od ranije mozda jos u redu; tada se samo ponovo prati, od prvog slanja.
    EnqueueResult res = store_local(q, r, block, true, true);
    if (res == ENQ_NO_MEMORY)
        dlq_add(r.queueId, r.connId, r.messageId, block);    // ostaje dostupna za novi pokusaj
    block_release(block);

    reply(r, res == ENQ_NO_MEMORY ? R_NO_BUFFER : R_OK);
    if (res == ENQ_DUPLICATE_DELIVERED)
        notify(r.connId, r.queueId, r.messageId, N_DELIVERED);
    else if (res == ENQ_ADDED)
        deliver_next(r.queueId);
}

// Zahtevi procesa su u RQ ispred ovog, pa posle njega nema novih poruka istog procesa.
static void on_client_gone(const Request& r)
{
    queue_unsubscribe(r.connId);
    dlq_purge_client(r.connId);
    pending_remove_client(r.connId);
}

static DWORD WINAPI td_thread(LPVOID)
{
    Request r = {};
    while (ring_pop(g_rq, &r)) {
        switch (r.type) {
        case REQ_SUBSCRIBE:   on_subscribe(r);   break;
        case REQ_SEND:        on_send(r);        break;
        case REQ_GET_DEAD:    on_get_dead(r);    break;
        case REQ_RESEND:      on_resend(r);      break;
        case REQ_CONFIRM:     on_confirm(r);     break;
        case REQ_CLIENT_GONE: on_client_gone(r); break;
        default:              break;
        }
    }
    return 0;
}

//  upravljanje niti

bool td_start()
{
    if (s_thread != NULL || g_rq == NULL)
        return false;
    s_thread = CreateThread(NULL, 0, td_thread, NULL, 0, NULL);
    return s_thread != NULL;
}

void td_wake()
{
    if (g_rq != NULL)
        ring_close(g_rq);
}

int td_handles(HANDLE* out, int max)
{
    if (s_thread == NULL || max < 1)
        return 0;
    out[0] = s_thread;
    return 1;
}

void td_destroy()
{
    if (s_thread != NULL) {
        CloseHandle(s_thread);
        s_thread = NULL;
    }
}
