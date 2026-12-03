// protocol.h - okviri [TIP][DUZINA][PODACI] (korak 1.3, prvi deo). Poglavlje 3.2 i 3.3 plana.
// proto_* funkcije za okvire izmedju servisa koristi drugi deo (TS i TV).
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

#pragma pack(push, 1)
struct FrameHeader { uint32_t type; uint32_t length; };           // u mreznom redosledu
#pragma pack(pop)

// Sastavlja zaglavlje, telo i sadrzaj u jedan bafer i salje jednim net_send_all.
bool     frame_send(SOCKET s, uint32_t type, const void* body, uint32_t bodyLen,
                    const void* data, uint32_t dataLen);
// Najveca dozvoljena DUZINA za tip okvira; 0 = nepoznat tip.
uint32_t frame_max_length(uint32_t type);

// Okviri izmedju servisa (poglavlje 3.3)
bool proto_send_hello(SOCKET s, int serviceId, const int* queueIds, int count);
bool proto_send_msg(SOCKET s, const OutFrame* f);
bool proto_send_ack(SOCKET s, int queueId, int messageId, int senderConnId);
bool frame_read_header(SOCKET s, FrameHeader* h);    // proverava DUZINU prema tipu okvira
bool proto_read_hello(SOCKET s, uint32_t len, int* peerServiceId, int* queueIds, int maxCount, int* count);
bool proto_read_msg(SOCKET s, uint32_t len, InMsg* out);   // sadrzaj ide u blok iz pool-a
bool proto_read_ack(SOCKET s, uint32_t len, int* queueId, int* messageId, int* senderConnId);
