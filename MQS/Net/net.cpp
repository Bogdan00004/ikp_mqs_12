// net.cpp - PRAZNA IMPLEMENTACIJA. Prvi deo je zamenjuje pravom u koraku 1.3.
#include "net.h"

bool net_init() { return false; }
void net_cleanup() {}
bool net_send_all(SOCKET s, const void* buf, int len) { (void)s; (void)buf; (void)len; return false; }
bool net_recv_all(SOCKET s, void* buf, int len) { (void)s; (void)buf; (void)len; return false; }
