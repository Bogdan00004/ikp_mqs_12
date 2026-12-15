// common.h - zajednicka podesavanja i konstante; ukljucuje se prvi u svakom fajlu.
#pragma once

#define WIN32_LEAN_AND_MEAN             // bez rpcndr.h i slicnog (tamo je makro small)
#define NOMINMAX                        // bez makroa min i max
#define FD_SETSIZE 256                  // pre winsock2.h: 255 procesa + listening soket
#include <winsock2.h>
#include <windows.h>
#include <stdint.h>

#pragma comment(lib, "ws2_32.lib")      // svi exe projekti dobijaju WinSock preko ovoga

constexpr int MAX_MESSAGE_SIZE = 1024;
constexpr int POOL_BLOCKS = 16384;
constexpr int WORKER_COUNT = 4;
constexpr int MAX_SENDS = 4;    // prvo slanje + 3 ponovna
constexpr int RING_INITIAL = 1024;
constexpr int RING_MAX = 16384;
constexpr int MAX_CLIENTS = 255;
constexpr int DEAD_PART_SIZE = 100;
constexpr int RECONNECT_MS = 1000;
constexpr int SELECT_TIMEOUT_MS = 100;

struct ServiceConfig {
    int  serviceId;      // 1 ili 2: servis 1 slusa na peerPort, servis 2 se povezuje
    int  T_ms;           // vreme cekanja potvrde
    int  localPort;      // port za procese
    int  peerPort;       // port veze izmedju servisa
    char peerHost[64];   // adresa drugog servisa (koristi samo servis 2)
    int* queueIds;       // lokalni redovi
    int  queueCount;
};

struct Ring;

// Definisani su u Mqs/main.cpp. Koristi ih samo projekat Mqs; testovi koji ih
// trebaju (npr. test radnika trazi g_jobs) definisu ih sami.
extern ServiceConfig g_cfg;
extern volatile LONG g_shutdown;        // 1 = servis se gasi
extern Ring* g_rq, * g_po, * g_jobs;      // RQ, PO i red poslova