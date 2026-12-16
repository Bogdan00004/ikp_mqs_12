// mqs_client.cpp - jedna TCP veza ka lokalnom servisu i nit koja cita sve sto servis
// salje: odgovore na zahteve, poruke, obavestenja i neisporucene poruke.
#include <stdlib.h>
#include <string.h>
#include "mqs_client.h"
#include "net.h"
#include "protocol.h"

constexpr int DEFAULT_TIMEOUT_MS = 10000;
constexpr int JOIN_TIMEOUT_MS = 2000;
constexpr int MAX_SUBSCRIPTIONS = 64;

struct Subscription { int queueId; MqsMessageCallback cb; };

// Zahtev koji ceka odgovor. Postoji najvise jedan (drzi se s_reqCs), a polja stiti s_stCs.
struct Pending {
    bool active;                // zahtev je poslat i ceka se odgovor
    bool done;                  // odgovor je stigao ili je veza prekinuta
    int  reqType;               // ReqType
    int  queueId;
    int  messageId;
    int  code;                  // ResultCode ili MQS_ERR_*
    MqsDeadLetter* dead;        // GetDeadLetters: lista koja se sastavlja
    int  deadCount;
    int  deadCap;
    bool deadFailed;            // nestalo je memorije dok se lista sastavljala
};

static SOCKET s_sock = INVALID_SOCKET;
static HANDLE s_thread = NULL;
static HANDLE s_evReply = NULL;               // postavlja se kad zahtev dobije odgovor
static CRITICAL_SECTION s_reqCs;              // jedan zahtev u isto vreme
static CRITICAL_SECTION s_sendCs;             // pisanje na soket (zahtevi i potvrde)
static CRITICAL_SECTION s_stCs;               // s_connected, s_p i s_subs
static bool s_csReady = false;                // kriticne sekcije i dogadjaj postoje (prave se jednom)
static bool s_inited = false;                 // soket i nit za prijem postoje
static bool s_stuck = false;                  // nit za prijem nije stigla da se zavrsi
static bool s_connected = false;
static Pending s_p;
static Subscription s_subs[MAX_SUBSCRIPTIONS];
static int s_subCount = 0;
static MqsNotifyCallback s_notifyCb = NULL;   // stiti ga s_stCs, cim postoji
static volatile LONG s_timeoutMs = DEFAULT_TIMEOUT_MS;

//  slanje

// Neuspelo pisanje ostavlja okvir napola poslat, pa se veza prekida.
static bool finish_send(bool ok)
{
    if (!ok)
        shutdown(s_sock, SD_BOTH);
    return ok;
}

static bool send_subscribe(int queueId)
{
    EnterCriticalSection(&s_sendCs);
    bool ok = finish_send(proto_send_subscribe(s_sock, queueId));
    LeaveCriticalSection(&s_sendCs);
    return ok;
}

static bool send_send(int queueId, int messageId, bool needAck, const void* data, int size)
{
    EnterCriticalSection(&s_sendCs);
    bool ok = finish_send(proto_send_send(s_sock, queueId, messageId, needAck, data, size));
    LeaveCriticalSection(&s_sendCs);
    return ok;
}

static bool send_get_dead(int queueId)
{
    EnterCriticalSection(&s_sendCs);
    bool ok = finish_send(proto_send_get_dead(s_sock, queueId));
    LeaveCriticalSection(&s_sendCs);
    return ok;
}

static bool send_resend(int queueId, int messageId)
{
    EnterCriticalSection(&s_sendCs);
    bool ok = finish_send(proto_send_resend(s_sock, queueId, messageId));
    LeaveCriticalSection(&s_sendCs);
    return ok;
}

static bool send_confirm(int queueId, int messageId)
{
    EnterCriticalSection(&s_sendCs);
    bool ok = finish_send(proto_send_confirm(s_sock, queueId, messageId));
    LeaveCriticalSection(&s_sendCs);
    return ok;
}

//  zahtev i odgovor

static void free_dead_list(MqsDeadLetter* list, int count)
{
    for (int i = 0; i < count; ++i)
        free(list[i].data);
    free(list);
}

// Poziva se pod s_stCs.
static void clear_dead_locked()
{
    free_dead_list(s_p.dead, s_p.deadCount);
    s_p.dead = NULL;
    s_p.deadCount = 0;
    s_p.deadCap = 0;
}

// Poziva se pod s_stCs.
static void complete_locked(int code)
{
    s_p.done = true;
    s_p.code = code;
    SetEvent(s_evReply);
}

static bool begin_request(int reqType, int queueId, int messageId)
{
    EnterCriticalSection(&s_stCs);
    bool ok = s_connected;
    if (ok) {
        ResetEvent(s_evReply);
        s_p.active = true;
        s_p.done = false;
        s_p.reqType = reqType;
        s_p.queueId = queueId;
        s_p.messageId = messageId;
        s_p.code = 0;
        s_p.deadFailed = false;
    }
    LeaveCriticalSection(&s_stCs);
    return ok;
}

static int await_reply()
{
    WaitForSingleObject(s_evReply, (DWORD)s_timeoutMs);
    EnterCriticalSection(&s_stCs);
    int code = s_p.done ? s_p.code : MQS_ERR_TIMEOUT;
    LeaveCriticalSection(&s_stCs);
    return code;
}

// Zavrsava zahtev. Ako je GetDeadLetters uspeo, lista prelazi na pozivaoca.
static void end_request(MqsDeadLetter** list, int* count)
{
    EnterCriticalSection(&s_stCs);
    if (list != NULL && s_p.done && s_p.code == R_OK) {
        *list = s_p.dead;
        *count = s_p.deadCount;
        s_p.dead = NULL;
        s_p.deadCount = 0;
    }
    clear_dead_locked();
    s_p.active = false;
    LeaveCriticalSection(&s_stCs);
}

// Odgovor se prihvata samo ako odgovara zahtevu koji ceka; zakasneli odgovor (posle
// isteka vremena) se ignorise.
static void on_result(int reqType, int queueId, int messageId, int code)
{
    EnterCriticalSection(&s_stCs);
    bool matches = s_p.active && !s_p.done && s_p.reqType == reqType && s_p.queueId == queueId;
    if (matches && (reqType == REQ_SEND || reqType == REQ_RESEND))
        matches = s_p.messageId == messageId;
    if (matches) {
        clear_dead_locked();
        complete_locked(code);
    }
    LeaveCriticalSection(&s_stCs);
}

// Poziva se pod s_stCs.
static bool append_dead_locked(int messageId, const char* data, int size)
{
    if (s_p.deadCount == s_p.deadCap) {
        int cap = s_p.deadCap == 0 ? 128 : s_p.deadCap * 2;
        MqsDeadLetter* grown = (MqsDeadLetter*)realloc(s_p.dead, sizeof(MqsDeadLetter) * cap);
        if (grown == NULL)
            return false;
        s_p.dead = grown;
        s_p.deadCap = cap;
    }
    void* copy = malloc(size > 0 ? size : 1);
    if (copy == NULL)
        return false;
    memcpy(copy, data, size);
    MqsDeadLetter& d = s_p.dead[s_p.deadCount++];
    d.messageId = messageId;
    d.size = size;
    d.data = copy;
    return true;
}

static void on_dead_part(const DeadPart* part)
{
    EnterCriticalSection(&s_stCs);
    if (s_p.active && !s_p.done && s_p.reqType == REQ_GET_DEAD && s_p.queueId == part->queueId) {
        for (int i = 0; i < part->count && !s_p.deadFailed; ++i) {
            const DeadLetterView& v = part->items[i];
            if (!append_dead_locked(v.messageId, v.data, v.size)) {
                s_p.deadFailed = true;
                clear_dead_locked();
            }
        }
        if (part->last) {
            bool failed = s_p.deadFailed;
            if (failed)
                clear_dead_locked();
            complete_locked(failed ? R_NO_BUFFER : R_OK);
        }
    }
    LeaveCriticalSection(&s_stCs);
}

//  pretplate

static MqsMessageCallback find_callback(int queueId)
{
    MqsMessageCallback cb = NULL;
    EnterCriticalSection(&s_stCs);
    for (int i = 0; i < s_subCount; ++i) {
        if (s_subs[i].queueId == queueId) {
            cb = s_subs[i].cb;
            break;
        }
    }
    LeaveCriticalSection(&s_stCs);
    return cb;
}

// Upisuje callback za red i vraca prethodni (NULL ako ga nije bilo). False kad nema mesta.
static bool set_callback(int queueId, MqsMessageCallback cb, MqsMessageCallback* previous)
{
    bool ok = true;
    EnterCriticalSection(&s_stCs);
    *previous = NULL;
    int i = 0;
    while (i < s_subCount && s_subs[i].queueId != queueId)
        ++i;
    if (i < s_subCount) {
        *previous = s_subs[i].cb;
        s_subs[i].cb = cb;
    }
    else if (s_subCount < MAX_SUBSCRIPTIONS) {
        s_subs[s_subCount].queueId = queueId;
        s_subs[s_subCount].cb = cb;
        ++s_subCount;
    }
    else {
        ok = false;
    }
    LeaveCriticalSection(&s_stCs);
    return ok;
}

// Vraca stanje pre set_callback: previous == NULL znaci da reda nije ni bilo.
static void restore_callback(int queueId, MqsMessageCallback previous)
{
    EnterCriticalSection(&s_stCs);
    for (int i = 0; i < s_subCount; ++i) {
        if (s_subs[i].queueId != queueId)
            continue;
        if (previous != NULL) {
            s_subs[i].cb = previous;
        }
        else {
            s_subs[i] = s_subs[s_subCount - 1];
            --s_subCount;
        }
        break;
    }
    LeaveCriticalSection(&s_stCs);
}

//  nit za prijem

// Poziva se kad se veza prekine: nijedan poziv koji ceka ne sme da ostane da visi.
static void connection_lost()
{
    shutdown(s_sock, SD_BOTH);
    EnterCriticalSection(&s_stCs);
    s_connected = false;
    if (s_p.active && !s_p.done) {
        clear_dead_locked();
        complete_locked(MQS_ERR_CONNECTION);
    }
    LeaveCriticalSection(&s_stCs);
}

static bool handle_frame(const FrameHeader& h)
{
    switch (h.type) {
    case F_RESULT: {
        int reqType = 0, queueId = 0, messageId = 0, code = 0;
        if (!proto_read_result(s_sock, h.length, &reqType, &queueId, &messageId, &code))
            return false;
        on_result(reqType, queueId, messageId, code);
        return true;
    }
    case F_DEAD_LETTERS: {
        DeadPart part = {};
        if (!proto_read_dead_part(s_sock, h.length, &part))
            return false;
        on_dead_part(&part);
        proto_free_dead_part(&part);
        return true;
    }
    case F_DELIVER: {
        char buf[MAX_MESSAGE_SIZE];
        int queueId = 0, messageId = 0, size = 0;
        if (!proto_read_deliver(s_sock, h.length, &queueId, &messageId, buf, sizeof(buf), &size))
            return false;
        MqsMessageCallback cb = find_callback(queueId);
        if (cb == NULL)
            return true;                    // red bez pretplate: poruka se ne potvrdjuje
        cb(queueId, messageId, buf, size);
        return send_confirm(queueId, messageId);
    }
    case F_NOTIFY: {
        int queueId = 0, messageId = 0, status = 0;
        if (!proto_read_notify(s_sock, h.length, &queueId, &messageId, &status))
            return false;
        EnterCriticalSection(&s_stCs);
        MqsNotifyCallback cb = s_notifyCb;
        LeaveCriticalSection(&s_stCs);
        if (cb != NULL)
            cb(queueId, messageId, status);
        return true;
    }
    default:
        return false;                       // servis ne sme da posalje ostale tipove
    }
}

static bool is_connected()
{
    EnterCriticalSection(&s_stCs);
    bool connected = s_connected;
    LeaveCriticalSection(&s_stCs);
    return connected;
}

// Nit ne ceka beskonacno u recv: na Windowsu je ne budi shutdown iz druge niti, pa se
// na svakih SELECT_TIMEOUT_MS proverava da li je MqsDisconnect trazio zatvaranje.
static DWORD WINAPI reader_thread(LPVOID)
{
    FrameHeader h = {};
    while (is_connected()) {
        int ready = net_wait_readable(s_sock, SELECT_TIMEOUT_MS);
        if (ready < 0)
            break;
        if (ready == 0)
            continue;
        if (!frame_read_header(s_sock, &h) || !handle_frame(h))
            break;
    }
    connection_lost();
    return 0;
}

//  veza

// Poziva se kad nit za prijem vise ne radi. Kriticne sekcije i dogadjaj ostaju za ceo
// proces, da se ne bi unistili dok ih neka nit jos napusta.
static void release_resources()
{
    EnterCriticalSection(&s_reqCs);         // zahtev koji je jos u toku mora da izadje
    LeaveCriticalSection(&s_reqCs);
    if (s_thread != NULL)
        CloseHandle(s_thread);
    closesocket(s_sock);
    free_dead_list(s_p.dead, s_p.deadCount);
    memset(&s_p, 0, sizeof(s_p));
    s_subCount = 0;
    s_thread = NULL;
    s_sock = INVALID_SOCKET;
    s_inited = false;
    s_stuck = false;
    net_cleanup();
}

bool MqsConnect(const char* host, int port)
{
    if (s_inited) {
        // Veza postoji; moze se ponovo povezati samo ako je prethodni MqsDisconnect odustao od
        // niti zaglavljene u povratnom pozivu, a ona se u medjuvremenu zavrsila.
        if (!s_stuck || WaitForSingleObject(s_thread, 0) != WAIT_OBJECT_0)
            return false;
        release_resources();
    }
    if (!net_init())
        return false;
    SOCKET sock = net_connect(host, port);
    if (sock == INVALID_SOCKET) {
        net_cleanup();
        return false;
    }

    if (!s_csReady) {
        s_evReply = CreateEvent(NULL, TRUE, FALSE, NULL);   // rucni reset: zahtev ga sam resetuje
        if (s_evReply == NULL) {
            closesocket(sock);
            net_cleanup();
            return false;
        }
        InitializeCriticalSection(&s_reqCs);
        InitializeCriticalSection(&s_sendCs);
        InitializeCriticalSection(&s_stCs);
        s_csReady = true;
    }
    memset(&s_p, 0, sizeof(s_p));
    s_subCount = 0;
    s_sock = sock;
    s_connected = true;
    s_inited = true;
    s_stuck = false;

    s_thread = CreateThread(NULL, 0, reader_thread, NULL, 0, NULL);
    if (s_thread == NULL) {
        s_connected = false;
        release_resources();
        return false;
    }
    return true;
}

void MqsDisconnect()
{
    if (!s_inited || s_stuck)
        return;

    EnterCriticalSection(&s_stCs);
    s_connected = false;
    if (s_p.active && !s_p.done) {
        clear_dead_locked();
        complete_locked(MQS_ERR_CONNECTION);
    }
    LeaveCriticalSection(&s_stCs);

    shutdown(s_sock, SD_BOTH);             // servis odmah vidi da je veza zatvorena
    if (WaitForSingleObject(s_thread, JOIN_TIMEOUT_MS) != WAIT_OBJECT_0) {
        // Nit je zaglavljena u povratnom pozivu aplikacije. Resursi ostaju dok se ona ne
        // vrati, da ih ne bi koristila posle brisanja.
        s_stuck = true;
        return;
    }
    release_resources();
}

void MqsSetNotifyCallback(MqsNotifyCallback cb)
{
    if (!s_csReady) {                       // jos nema niti koja bi je citala
        s_notifyCb = cb;
        return;
    }
    EnterCriticalSection(&s_stCs);
    s_notifyCb = cb;
    LeaveCriticalSection(&s_stCs);
}

void MqsSetRequestTimeout(int ms)
{
    if (ms > 0)
        s_timeoutMs = ms;
}

//  zahtevi

int MqsSubscribe(int queueId, MqsMessageCallback cb)
{
    if (cb == NULL)
        return MQS_ERR_ARGUMENT;
    if (!s_csReady)
        return MQS_ERR_CONNECTION;

    EnterCriticalSection(&s_reqCs);
    int code = MQS_ERR_CONNECTION;
    if (begin_request(REQ_SUBSCRIBE, queueId, 0)) {
        // Poruka moze da stigne pre odgovora na pretplatu, pa callback mora da postoji pre slanja.
        MqsMessageCallback previous = NULL;
        if (!set_callback(queueId, cb, &previous)) {
            code = R_NO_BUFFER;
        }
        else {
            code = send_subscribe(queueId) ? await_reply() : MQS_ERR_CONNECTION;
            // Pri isteku vremena nije poznato da li je servis upisao pretplatu, pa callback ostaje.
            if (code != R_OK && code != MQS_ERR_TIMEOUT)
                restore_callback(queueId, previous);
        }
        end_request(NULL, NULL);
    }
    LeaveCriticalSection(&s_reqCs);
    return code;
}

int SendMessage(int queueId, int messageId, void* message, int messageSize, bool needAck)
{
    if (messageSize > MAX_MESSAGE_SIZE)
        return R_TOO_BIG;
    if (messageSize < 0 || (message == NULL && messageSize > 0))
        return MQS_ERR_ARGUMENT;
    if (!s_csReady)
        return MQS_ERR_CONNECTION;

    EnterCriticalSection(&s_reqCs);
    int code = MQS_ERR_CONNECTION;
    if (begin_request(REQ_SEND, queueId, messageId)) {
        code = send_send(queueId, messageId, needAck, message, messageSize) ? await_reply()
            : MQS_ERR_CONNECTION;
        end_request(NULL, NULL);
    }
    LeaveCriticalSection(&s_reqCs);
    return code;
}

int GetDeadLetters(int queueId, MqsDeadLetter** list, int* count)
{
    if (list == NULL || count == NULL)
        return MQS_ERR_ARGUMENT;
    *list = NULL;
    *count = 0;
    if (!s_csReady)
        return MQS_ERR_CONNECTION;

    EnterCriticalSection(&s_reqCs);
    int code = MQS_ERR_CONNECTION;
    if (begin_request(REQ_GET_DEAD, queueId, 0)) {
        code = send_get_dead(queueId) ? await_reply() : MQS_ERR_CONNECTION;
        end_request(list, count);
    }
    LeaveCriticalSection(&s_reqCs);
    return code;
}

void MqsFreeDeadLetters(MqsDeadLetter* list, int count)
{
    free_dead_list(list, count);
}

int Resend(int queueId, int messageId)
{
    if (!s_csReady)
        return MQS_ERR_CONNECTION;

    EnterCriticalSection(&s_reqCs);
    int code = MQS_ERR_CONNECTION;
    if (begin_request(REQ_RESEND, queueId, messageId)) {
        code = send_resend(queueId, messageId) ? await_reply() : MQS_ERR_CONNECTION;
        end_request(NULL, NULL);
    }
    LeaveCriticalSection(&s_reqCs);
    return code;
}