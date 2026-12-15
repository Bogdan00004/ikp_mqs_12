// protocol.h - okviri oblika [TIP][DUZINA][PODACI]. Sva cela polja idu u mreznom
// redosledu bajtova (htonl pri slanju, ntohl pri prijemu).
//
// Za svaki tip okvira postoji struktura tela (#pragma pack(1), bez popune) i par
// pack_<tip> / unpack_<tip> koji menjaju redosled bajtova svih polja na mestu.
// Sadrzaj poruke, ako ga okvir ima, ide odmah posle tela.
//
// Citanje ide u dva koraka: frame_read_header, pa proto_read_<tip> sa DUZINOM iz
// zaglavlja. Ako proto_read_* vrati false, tok bajtova vise nije pouzdan i vezu
// treba zatvoriti.
#pragma once
#include "mqs_types.h"

enum FrameType : uint32_t {
    F_SUBSCRIBE = 1, F_SEND, F_GET_DEAD, F_RESEND, F_CONFIRM,     // proces -> servis
    F_RESULT = 20, F_DEAD_LETTERS, F_DELIVER, F_NOTIFY,           // servis -> proces
    F_HELLO = 40, F_MSG, F_ACK                                    // servis <-> servis
};

enum ResultCode { R_OK = 0, R_UNKNOWN_QUEUE, R_TOO_BIG, R_DUPLICATE, R_NO_BUFFER,
                  R_NOT_FOUND, R_ALREADY_SUBSCRIBED, R_LINK_DOWN };
enum NotifyStatus { N_DELIVERED = 1, N_FAILED = 2 };

#define MAX_HELLO_QUEUES 1024        // najvise redova u jednom HELLO okviru

#pragma pack(push, 1)
struct FrameHeader { uint32_t type; uint32_t length; };

struct BodySubscribe { uint32_t queueId; };
struct BodySend      { uint32_t queueId, messageId; uint8_t needAck; uint32_t size; };        // + sadrzaj
struct BodyGetDead   { uint32_t queueId; };
struct BodyResend    { uint32_t queueId, messageId; };
struct BodyConfirm   { uint32_t queueId, messageId; };
struct BodyResult    { uint32_t reqType, queueId, messageId, code; };
struct BodyDeadPart  { uint32_t queueId, count, last; };    // + count puta { messageId, size, sadrzaj }
struct BodyDeliver   { uint32_t queueId, messageId, size; };                                  // + sadrzaj
struct BodyNotify    { uint32_t queueId, messageId, status; };
struct BodyHello     { uint32_t serviceId, count; };        // + count puta queueId
struct BodyMsg       { uint32_t queueId, messageId, senderServiceId, senderConnId;
                       uint8_t needAck; uint32_t size; };                                     // + sadrzaj
struct BodyAck       { uint32_t queueId, messageId, senderConnId; };
#pragma pack(pop)

static inline void pack_subscribe(BodySubscribe* b)   { b->queueId = htonl(b->queueId); }
static inline void unpack_subscribe(BodySubscribe* b) { b->queueId = ntohl(b->queueId); }
static inline void pack_send(BodySend* b)   { b->queueId = htonl(b->queueId); b->messageId = htonl(b->messageId); b->size = htonl(b->size); }
static inline void unpack_send(BodySend* b) { b->queueId = ntohl(b->queueId); b->messageId = ntohl(b->messageId); b->size = ntohl(b->size); }
static inline void pack_get_dead(BodyGetDead* b)   { b->queueId = htonl(b->queueId); }
static inline void unpack_get_dead(BodyGetDead* b) { b->queueId = ntohl(b->queueId); }
static inline void pack_resend(BodyResend* b)   { b->queueId = htonl(b->queueId); b->messageId = htonl(b->messageId); }
static inline void unpack_resend(BodyResend* b) { b->queueId = ntohl(b->queueId); b->messageId = ntohl(b->messageId); }
static inline void pack_confirm(BodyConfirm* b)   { b->queueId = htonl(b->queueId); b->messageId = htonl(b->messageId); }
static inline void unpack_confirm(BodyConfirm* b) { b->queueId = ntohl(b->queueId); b->messageId = ntohl(b->messageId); }
static inline void pack_result(BodyResult* b)   { b->reqType = htonl(b->reqType); b->queueId = htonl(b->queueId); b->messageId = htonl(b->messageId); b->code = htonl(b->code); }
static inline void unpack_result(BodyResult* b) { b->reqType = ntohl(b->reqType); b->queueId = ntohl(b->queueId); b->messageId = ntohl(b->messageId); b->code = ntohl(b->code); }
static inline void pack_dead_part(BodyDeadPart* b)   { b->queueId = htonl(b->queueId); b->count = htonl(b->count); b->last = htonl(b->last); }
static inline void unpack_dead_part(BodyDeadPart* b) { b->queueId = ntohl(b->queueId); b->count = ntohl(b->count); b->last = ntohl(b->last); }
static inline void pack_deliver(BodyDeliver* b)   { b->queueId = htonl(b->queueId); b->messageId = htonl(b->messageId); b->size = htonl(b->size); }
static inline void unpack_deliver(BodyDeliver* b) { b->queueId = ntohl(b->queueId); b->messageId = ntohl(b->messageId); b->size = ntohl(b->size); }
static inline void pack_notify(BodyNotify* b)   { b->queueId = htonl(b->queueId); b->messageId = htonl(b->messageId); b->status = htonl(b->status); }
static inline void unpack_notify(BodyNotify* b) { b->queueId = ntohl(b->queueId); b->messageId = ntohl(b->messageId); b->status = ntohl(b->status); }
static inline void pack_hello(BodyHello* b)   { b->serviceId = htonl(b->serviceId); b->count = htonl(b->count); }
static inline void unpack_hello(BodyHello* b) { b->serviceId = ntohl(b->serviceId); b->count = ntohl(b->count); }
static inline void pack_msg(BodyMsg* b)   { b->queueId = htonl(b->queueId); b->messageId = htonl(b->messageId); b->senderServiceId = htonl(b->senderServiceId); b->senderConnId = htonl(b->senderConnId); b->size = htonl(b->size); }
static inline void unpack_msg(BodyMsg* b) { b->queueId = ntohl(b->queueId); b->messageId = ntohl(b->messageId); b->senderServiceId = ntohl(b->senderServiceId); b->senderConnId = ntohl(b->senderConnId); b->size = ntohl(b->size); }
static inline void pack_ack(BodyAck* b)   { b->queueId = htonl(b->queueId); b->messageId = htonl(b->messageId); b->senderConnId = htonl(b->senderConnId); }
static inline void unpack_ack(BodyAck* b) { b->queueId = ntohl(b->queueId); b->messageId = ntohl(b->messageId); b->senderConnId = ntohl(b->senderConnId); }

// ---------------------------------------------------------------- osnova

// Sastavlja zaglavlje, telo i sadrzaj u jedan bafer i salje jednim net_send_all.
// Ne salje okvir koji bi primalac odbio zbog duzine.
bool     frame_send(SOCKET s, uint32_t type, const void* body, uint32_t bodyLen,
                    const void* data, uint32_t dataLen);
// Najveca dozvoljena DUZINA za tip okvira; 0 = nepoznat tip.
uint32_t frame_max_length(uint32_t type);
// Cita zaglavlje (vraca ga u host redosledu) i odbija nepoznat tip i DUZINU preko
// ogranicenja, pre nego sto ijedan bafer bude zauzet.
bool     frame_read_header(SOCKET s, FrameHeader* h);

// ---------------------------------------------------------------- proces -> servis

bool proto_send_subscribe(SOCKET s, int queueId);
bool proto_send_send(SOCKET s, int queueId, int messageId, bool needAck, const void* data, int size);
bool proto_send_get_dead(SOCKET s, int queueId);
bool proto_send_resend(SOCKET s, int queueId, int messageId);
bool proto_send_confirm(SOCKET s, int queueId, int messageId);

bool proto_read_subscribe(SOCKET s, uint32_t len, int* queueId);
// Sadrzaj ide u blok iz pool-a. Kad nema slobodnog bloka, sadrzaj se procita i baci,
// *block je NULL, a rezultat je true (tok ostaje ispravan).
bool proto_read_send(SOCKET s, uint32_t len, int* queueId, int* messageId, bool* needAck, MsgBlock** block);
bool proto_read_get_dead(SOCKET s, uint32_t len, int* queueId);
bool proto_read_resend(SOCKET s, uint32_t len, int* queueId, int* messageId);
bool proto_read_confirm(SOCKET s, uint32_t len, int* queueId, int* messageId);

// ---------------------------------------------------------------- servis -> proces

bool proto_send_result(SOCKET s, int reqType, int queueId, int messageId, int code);
bool proto_send_notify(SOCKET s, int queueId, int messageId, int status);
bool proto_send_deliver(SOCKET s, int queueId, int messageId, const void* data, int size);

bool proto_read_result(SOCKET s, uint32_t len, int* reqType, int* queueId, int* messageId, int* code);
bool proto_read_notify(SOCKET s, uint32_t len, int* queueId, int* messageId, int* status);
// Sadrzaj se upisuje u buf (velicine bufSize); false ako ne staje.
bool proto_read_deliver(SOCKET s, uint32_t len, int* queueId, int* messageId, void* buf, int bufSize, int* size);

// Odgovor na GetDeadLetters ide u delovima od najvise DEAD_PART_SIZE poruka;
// poslednji deo ima last = true.
bool proto_send_dead_part(SOCKET s, int queueId, const DeadItem* items, int count, bool last);
// Sastavlja telo dela u bafer sa hipa (za client_send); pozivalac ga oslobadja sa free.
bool proto_build_dead_part(int queueId, const DeadItem* items, int count, bool last,
                           char** body, uint32_t* bodyLen);

struct DeadLetterView { int messageId; int size; const char* data; };   // data pokazuje u DeadPart::raw
struct DeadPart {
    int            queueId;
    bool           last;
    int            count;
    DeadLetterView items[DEAD_PART_SIZE];
    char*          raw;                                // bafer sa hipa; oslobadja ga proto_free_dead_part
};
bool proto_read_dead_part(SOCKET s, uint32_t len, DeadPart* out);
void proto_free_dead_part(DeadPart* p);

// ---------------------------------------------------------------- servis <-> servis

bool proto_send_hello(SOCKET s, int serviceId, const int* queueIds, int count);
bool proto_send_msg(SOCKET s, const OutFrame* f);
bool proto_send_ack(SOCKET s, int queueId, int messageId, int senderConnId);
bool proto_read_hello(SOCKET s, uint32_t len, int* peerServiceId, int* queueIds, int maxCount, int* count);
bool proto_read_msg(SOCKET s, uint32_t len, InMsg* out);   // sadrzaj ide u blok iz pool-a, kao kod proto_read_send
bool proto_read_ack(SOCKET s, uint32_t len, int* queueId, int* messageId, int* senderConnId);
