// clients.cpp - PRAZNA IMPLEMENTACIJA. Prvi deo je zamenjuje pravom u koraku 1.4.
#include "clients.h"

Client* clients_acquire(int connId) { (void)connId; return NULL; }
void    clients_release(Client* c) { (void)c; }
bool    client_send(Client* c, uint32_t type, const void* body, uint32_t bodyLen,
                    const void* data, uint32_t dataLen)
{ (void)c; (void)type; (void)body; (void)bodyLen; (void)data; (void)dataLen; return false; }
void    clients_set_subscription(int connId, int queueId) { (void)connId; (void)queueId; }
void    clients_shutdown_all() {}
