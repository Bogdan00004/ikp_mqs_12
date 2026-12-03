// protocol.cpp - PRAZNA IMPLEMENTACIJA. Prvi deo je zamenjuje pravom u koraku 1.3.
#include "protocol.h"

bool     frame_send(SOCKET s, uint32_t type, const void* body, uint32_t bodyLen,
                    const void* data, uint32_t dataLen)
{ (void)s; (void)type; (void)body; (void)bodyLen; (void)data; (void)dataLen; return false; }
uint32_t frame_max_length(uint32_t type) { (void)type; return 0; }

bool proto_send_hello(SOCKET s, int serviceId, const int* queueIds, int count)
{ (void)s; (void)serviceId; (void)queueIds; (void)count; return false; }
bool proto_send_msg(SOCKET s, const OutFrame* f) { (void)s; (void)f; return false; }
bool proto_send_ack(SOCKET s, int queueId, int messageId, int senderConnId)
{ (void)s; (void)queueId; (void)messageId; (void)senderConnId; return false; }
bool frame_read_header(SOCKET s, FrameHeader* h) { (void)s; (void)h; return false; }
bool proto_read_hello(SOCKET s, uint32_t len, int* peerServiceId, int* queueIds, int maxCount, int* count)
{ (void)s; (void)len; (void)peerServiceId; (void)queueIds; (void)maxCount; (void)count; return false; }
bool proto_read_msg(SOCKET s, uint32_t len, InMsg* out) { (void)s; (void)len; (void)out; return false; }
bool proto_read_ack(SOCKET s, uint32_t len, int* queueId, int* messageId, int* senderConnId)
{ (void)s; (void)len; (void)queueId; (void)messageId; (void)senderConnId; return false; }
