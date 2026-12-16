// net.cpp - mrezne funkcije koje dele servis i biblioteka za procese.
#include "net.h"
#include <ws2tcpip.h>
#include <stdio.h>
#include <string.h>

bool net_init()
{
    WSADATA wsa;
    return WSAStartup(MAKEWORD(2, 2), &wsa) == 0;
}

void net_cleanup()
{
    WSACleanup();
}

int net_wait_readable(SOCKET s, int timeoutMs)
{
    fd_set readSet;
    FD_ZERO(&readSet);
    FD_SET(s, &readSet);
    timeval tv;
    tv.tv_sec = timeoutMs / 1000;
    tv.tv_usec = (timeoutMs % 1000) * 1000;
    int n = select((int)s + 1, &readSet, NULL, NULL, &tv);       // prvi argument Windows ignorise
    if (n == SOCKET_ERROR)
        return -1;
    return n > 0 ? 1 : 0;
}

bool net_send_all(SOCKET s, const void* buf, int len)
{
    if (len < 0)
        return false;
    const char* p = (const char*)buf;
    while (len > 0) {
        int n = send(s, p, len, 0);
        if (n == SOCKET_ERROR || n <= 0)
            return false;
        p += n;
        len -= n;
    }
    return true;
}

bool net_recv_all(SOCKET s, void* buf, int len)
{
    if (len < 0)
        return false;
    char* p = (char*)buf;
    while (len > 0) {
        int n = recv(s, p, len, 0);
        if (n == SOCKET_ERROR || n <= 0)      // greska, istek SO_RCVTIMEO ili druga strana je zatvorila vezu
            return false;
        p += n;
        len -= n;
    }
    return true;
}

SOCKET net_listen(const char* bindAddr, int port, int backlog)
{
    SOCKET s = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
    if (s == INVALID_SOCKET)
        return INVALID_SOCKET;

    sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons((unsigned short)port);
    addr.sin_addr.s_addr = (bindAddr != NULL) ? inet_addr(bindAddr) : htonl(INADDR_ANY);

    if (addr.sin_addr.s_addr == INADDR_NONE ||
        bind(s, (const sockaddr*)&addr, sizeof(addr)) != 0 ||
        listen(s, backlog) != 0) {
        closesocket(s);
        return INVALID_SOCKET;
    }
    return s;
}

SOCKET net_connect(const char* host, int port)
{
    char portText[16];
    sprintf(portText, "%d", port);

    addrinfo hints;
    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_protocol = IPPROTO_TCP;

    addrinfo* list = NULL;
    if (getaddrinfo(host, portText, &hints, &list) != 0)
        return INVALID_SOCKET;

    SOCKET s = INVALID_SOCKET;
    for (addrinfo* ai = list; ai != NULL; ai = ai->ai_next) {
        SOCKET c = socket(ai->ai_family, ai->ai_socktype, ai->ai_protocol);
        if (c == INVALID_SOCKET)
            continue;
        if (connect(c, ai->ai_addr, (int)ai->ai_addrlen) == 0) {
            s = c;
            break;
        }
        closesocket(c);
    }
    freeaddrinfo(list);

    if (s != INVALID_SOCKET)
        net_set_nodelay(s);
    return s;
}

int net_local_port(SOCKET s)
{
    sockaddr_in addr;
    int len = sizeof(addr);
    if (getsockname(s, (sockaddr*)&addr, &len) != 0)
        return -1;
    return (int)ntohs(addr.sin_port);
}

void net_set_nodelay(SOCKET s)
{
    int one = 1;
    setsockopt(s, IPPROTO_TCP, TCP_NODELAY, (const char*)&one, sizeof(one));
}
