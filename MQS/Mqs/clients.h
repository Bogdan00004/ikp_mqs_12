// clients.h - tabela povezanih procesa.
// Tabela drzi jednu referencu na svakog klijenta. Ko god ga koristi van tabele uzima svoju
// (clients_acquire) i vraca je (clients_release), pa soket ostaje otvoren dok ga neko koristi.
#pragma once
#include "mqs_types.h"

struct Client;
struct ClientInfo { int connId; SOCKET sock; };

bool    clients_init();
void    clients_destroy();                   // posle gasenja svih niti; zatvara sve preostale veze

int     clients_add(SOCKET s);               // vraca connId (> 0) ili 0 kad je tabela puna; soket tada ostaje pozivaocu
bool    clients_remove(int connId);          // izbacuje iz tabele i zatvara vezu; false ako je vec uklonjen
Client* clients_acquire(int connId);         // povecava brojac; NULL ako veze vise nema
void    clients_release(Client* c);
int     clients_snapshot(ClientInfo* out, int max);          // kopija spiska za select; vraca broj upisanih

bool    client_send(Client* c, uint32_t type, const void* body, uint32_t bodyLen,
    const void* data, uint32_t dataLen);     // pod kriticnom sekcijom klijenta

void    clients_set_subscription(int connId, int queueId);   // TD upisuje pretplatu
int     clients_get_subscription(int connId);                // -1 kad klijent nije pretplacen ili ga nema
void    clients_shutdown_all();              // gasenje: shutdown(SD_BOTH) na svim soketima