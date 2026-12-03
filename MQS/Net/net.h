// net.h - osnovne mrezne funkcije (korak 1.3, prvi deo). Poglavlje 3 plana.
#pragma once
#include "common.h"

bool net_init();                                    // WSAStartup
void net_cleanup();                                 // WSACleanup
bool net_send_all(SOCKET s, const void* buf, int len);   // ponavlja send dok ne ode sve
bool net_recv_all(SOCKET s, void* buf, int len);         // tacno len bajtova; 0 ili greska = false
