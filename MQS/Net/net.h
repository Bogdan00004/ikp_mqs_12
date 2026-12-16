// net.h - mrezne funkcije koje dele servis i biblioteka za procese.
#pragma once
#include "common.h"

bool   net_init();                                        // WSAStartup
void   net_cleanup();                                     // WSACleanup
bool   net_send_all(SOCKET s, const void* buf, int len);  // ponavlja send dok ne ode sve
bool   net_recv_all(SOCKET s, void* buf, int len);        // tacno len bajtova; 0 ili greska = false
int    net_wait_readable(SOCKET s, int timeoutMs);

// Listening soket. bindAddr NULL = sve mreze, "127.0.0.1" = samo ovaj racunar.
// port 0 = sistem bira slobodan port (procitaj ga sa net_local_port).
SOCKET net_listen(const char* bindAddr, int port, int backlog);
SOCKET net_connect(const char* host, int port);           // INVALID_SOCKET pri gresci
int    net_local_port(SOCKET s);                          // -1 pri gresci
void   net_set_nodelay(SOCKET s);                         // iskljucuje Nagle (net_connect to vec radi)
