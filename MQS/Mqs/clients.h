// clients.h - tabela povezanih procesa (korak 1.4, prvi deo). Poglavlje 3.3 plana.
#pragma once
#include "mqs_types.h"

struct Client;
Client* clients_acquire(int connId);         // povecava brojac; NULL ako veze vise nema
void    clients_release(Client* c);
bool    client_send(Client* c, uint32_t type, const void* body, uint32_t bodyLen,
                    const void* data, uint32_t dataLen);     // pod kriticnom sekcijom klijenta
void    clients_set_subscription(int connId, int queueId);   // TD upisuje pretplatu
void    clients_shutdown_all();              // gasenje: shutdown(SD_BOTH) na svim soketima
