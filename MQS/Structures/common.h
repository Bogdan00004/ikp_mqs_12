// common.h - ukljucuje se prvi u svakom fajlu (poglavlje 3.1 plana).
#pragma once

#define FD_SETSIZE 256                  // pre winsock2.h: 255 procesa + listening soket
#include <winsock2.h>
#include <windows.h>
#include <stdint.h>

#pragma comment(lib, "ws2_32.lib")      // svi exe projekti dobijaju WinSock preko ovoga

#define MAX_MESSAGE_SIZE  1024
#define POOL_BLOCKS       16384
#define WORKER_COUNT      4
#define MAX_SENDS         4             // prvo slanje + 3 ponovna
#define RING_INITIAL      1024
#define RING_MAX          16384
#define MAX_CLIENTS       255
#define DEAD_PART_SIZE    100
#define RECONNECT_MS      1000
#define SELECT_TIMEOUT_MS 100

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

// Definisani su u Mqs/main.cpp. Samo projekat Mqs ih koristi, pa ih UnitTests
// i StressTest definisu sami ako im zatrebaju (npr. test radnika trazi g_jobs).
extern ServiceConfig g_cfg;
extern volatile LONG g_shutdown;        // 1 = servis se gasi
extern Ring *g_rq, *g_po, *g_jobs;      // RQ, PO i red poslova
