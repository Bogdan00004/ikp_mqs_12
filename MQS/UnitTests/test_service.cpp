// test_service.cpp - pokretanje i gasenje celog servisa u jednom procesu.
// Posle svakog gasenja ne sme da ostane nijedan handle, soket ni nit, a gasenje mora da uspe
// i dok procesi salju zahteve bez pauze.
#include <stdio.h>
#include <string.h>
#include "common.h"
#include <tlhelp32.h>
#include "clients.h"
#include "net.h"
#include "protocol.h"
#include "service.h"
#include "test_util.h"
#include "tk.h"

constexpr int  TEST_POOL = 2048;
constexpr int  CYCLES = 50;
constexpr int  SENDERS = 4;
constexpr int  SEND_SIZE = 512;
constexpr int  HANDLE_SLACK = 4;               // sitna odstupanja koja ne rastu sa brojem krugova
constexpr DWORD STOP_LIMIT_MS = 2000;          // gasenje dok procesi citaju odgovore
constexpr DWORD STOP_LIMIT_STUCK_MS = 8000;    // proces koji ne cita: ogranicava ga istek slanja

static int s_queues[3] = { 1, 2, 3 };

static void set_config(int localPort)
{
    memset(&g_cfg, 0, sizeof(g_cfg));
    g_cfg.serviceId = 1;
    g_cfg.T_ms = 5000;
    g_cfg.localPort = localPort;               // 0: sistem bira slobodan port
    g_cfg.queueIds = s_queues;
    g_cfg.queueCount = 3;
}

static int thread_count()
{
    DWORD pid = GetCurrentProcessId();
    int n = 0;
    HANDLE snap = CreateToolhelp32Snapshot(TH32CS_SNAPTHREAD, 0);
    if (snap == INVALID_HANDLE_VALUE)
        return -1;
    THREADENTRY32 te = {};
    te.dwSize = sizeof(te);
    if (Thread32First(snap, &te)) {
        do {
            if (te.th32OwnerProcessID == pid)
                ++n;
        } while (Thread32Next(snap, &te));
    }
    CloseHandle(snap);
    return n;
}

static DWORD handle_count()
{
    DWORD n = 0;
    GetProcessHandleCount(GetCurrentProcess(), &n);
    return n;
}

// Niti koje su se upravo zavrsile mogu jos kratko da stoje na spisku.
static bool threads_settle(int expected)
{
    DWORD t0 = GetTickCount();
    while (thread_count() > expected) {
        if (GetTickCount() - t0 > 2000)
            return false;
        Sleep(10);
    }
    return true;
}

static int client_count()
{
    ClientInfo list[MAX_CLIENTS] = {};
    return clients_snapshot(list, MAX_CLIENTS);
}

// TK mora da primi vezu i unese je u tabelu.
static bool wait_client_count(int want, int ms)
{
    DWORD t0 = GetTickCount();
    while (client_count() != want) {
        if (GetTickCount() - t0 > (DWORD)ms)
            return false;
        Sleep(5);
    }
    return true;
}

static bool nothing_running()
{
    return tk_local_port() == -1 && g_rq == NULL && g_po == NULL && g_jobs == NULL && client_count() == 0;
}

// Odgovori poslati pre gasenja mogu jos da stoje na vezi; posle njih veza mora da bude zatvorena.
static bool closed_after_replies(SOCKET s, int ms)
{
    char buf[512] = {};
    while (net_wait_readable(s, ms) == 1)
        if (recv(s, buf, sizeof(buf), 0) <= 0)
            return true;
    return false;
}

// Jedan pun krug. Na parnim krugovima ostaje povezan proces sa zahtevima u redu zahteva.
static bool run_cycle(int i)
{
    const char* error = NULL;
    if (!service_start(TEST_POOL, &error))
        return false;

    bool ok = tk_local_port() > 0 && g_rq != NULL && g_po != NULL && g_jobs != NULL;
    SOCKET c = INVALID_SOCKET;
    if (ok && i % 2 == 0) {
        char data[SEND_SIZE] = {};
        c = net_connect("127.0.0.1", tk_local_port());
        ok = c != INVALID_SOCKET && proto_send_subscribe(c, 1) &&
            proto_send_send(c, 2, i, true, data, SEND_SIZE) && wait_client_count(1, 2000);
    }

    ok = service_stop() && ok;
    if (c != INVALID_SOCKET) {                 // servis je zatvorio vezu
        ok = closed_after_replies(c, 2000) && ok;
        closesocket(c);
    }
    return nothing_running() && ok;
}

static void test_not_started()
{
    CHECK(service_stop());                     // nista nije pokrenuto
    const char* error = NULL;
    CHECK(!service_start(0, &error) && error != NULL && error[0] != '\0');
    error = NULL;
    CHECK(!service_start(-3, &error) && error != NULL);
    CHECK(nothing_running());
    CHECK(service_stop());
}

static void test_cycles(int threadsBase, DWORD handlesBase)
{
    set_config(0);
    for (int i = 0; i < CYCLES; ++i)
        CHECK(run_cycle(i));
    CHECK(threads_settle(threadsBase));
    CHECK(handle_count() <= handlesBase + HANDLE_SLACK);
}

static void test_start_failure(int threadsBase, DWORD handlesBase)
{
    SOCKET taken = net_listen(NULL, 0, 1);
    CHECK(taken != INVALID_SOCKET);
    set_config(net_local_port(taken));

    const char* error = NULL;
    CHECK(!service_start(TEST_POOL, &error));      // port je zauzet
    CHECK(error != NULL && error[0] != '\0');
    CHECK(nothing_running());
    CHECK(threads_settle(threadsBase));
    CHECK(handle_count() <= handlesBase + HANDLE_SLACK);
    CHECK(service_stop());
    closesocket(taken);

    // Posle neuspeha servis se normalno pokrece, a drugi start dok radi se odbija.
    set_config(0);
    CHECK(service_start(TEST_POOL, &error));
    int port = tk_local_port();
    error = NULL;
    CHECK(!service_start(TEST_POOL, &error) && error != NULL);
    CHECK(tk_local_port() == port);
    CHECK(service_stop());
    CHECK(nothing_running());
}

struct Sender {
    SOCKET        sock;
    HANDLE        sendThread;
    HANDLE        readThread;
    volatile LONG sent;
};

static DWORD WINAPI sender_thread(LPVOID p)
{
    Sender* s = (Sender*)p;
    char data[SEND_SIZE] = {};
    for (int i = 0; proto_send_send(s->sock, 1, i, i % 2 == 0, data, SEND_SIZE); ++i)
        InterlockedIncrement(&s->sent);
    return 0;
}

static DWORD WINAPI reader_thread(LPVOID p)
{
    Sender* s = (Sender*)p;
    char buf[512] = {};
    while (recv(s->sock, buf, sizeof(buf), 0) > 0) {
    }
    return 0;
}

// Procesi salju zahteve bez pauze dok se servis gasi. Ako ne citaju odgovore, radnici
// zastaju u slanju, pa gasenje zavisi od prekida tih slanja.
static void test_stop_under_load(bool readReplies, DWORD limitMs)
{
    set_config(0);
    const char* error = NULL;
    CHECK(service_start(TEST_POOL, &error));
    int port = tk_local_port();

    Sender senders[SENDERS] = {};
    for (int i = 0; i < SENDERS; ++i) {
        senders[i].sock = net_connect("127.0.0.1", port);
        CHECK(senders[i].sock != INVALID_SOCKET);
        if (senders[i].sock == INVALID_SOCKET)
            continue;
        int rcvBuf = 1024;                     // mali prijemni bafer: odgovori se brzo nagomilaju
        setsockopt(senders[i].sock, SOL_SOCKET, SO_RCVBUF, (const char*)&rcvBuf, sizeof(rcvBuf));
        senders[i].sendThread = CreateThread(NULL, 0, sender_thread, &senders[i], 0, NULL);
        if (readReplies)
            senders[i].readThread = CreateThread(NULL, 0, reader_thread, &senders[i], 0, NULL);
    }
    Sleep(500);

    DWORD t0 = GetTickCount();
    CHECK(service_stop());
    DWORD took = GetTickCount() - t0;
    printf("  gasenje pod opterecenjem (%s): %lu ms\n", readReplies ? "procesi citaju" : "procesi ne citaju",
        (unsigned long)took);
    CHECK(took < limitMs);
    CHECK(nothing_running());

    // Procesi koji nisu citali pocinju tek sad, da bi ostatak odgovora stigao do njih i da
    // njihova slanja prestanu.
    for (int i = 0; i < SENDERS; ++i)
        if (!readReplies && senders[i].sock != INVALID_SOCKET)
            senders[i].readThread = CreateThread(NULL, 0, reader_thread, &senders[i], 0, NULL);

    for (int i = 0; i < SENDERS; ++i) {
        CHECK(senders[i].sent > 0);
        if (senders[i].sendThread != NULL) {
            CHECK(WaitForSingleObject(senders[i].sendThread, 10000) == WAIT_OBJECT_0);
            CloseHandle(senders[i].sendThread);
        }
        if (senders[i].readThread != NULL) {
            CHECK(WaitForSingleObject(senders[i].readThread, 10000) == WAIT_OBJECT_0);
            CloseHandle(senders[i].readThread);
        }
        if (senders[i].sock != INVALID_SOCKET)
            closesocket(senders[i].sock);
    }
}

void test_service()
{
    CHECK(net_init());                         // veze procesa ostaju upotrebljive i posle gasenja servisa
    test_not_started();

    // Prvi krug uvodi sve sto se pravi jednom po procesu (WinSock, tabele niti); posle njega
    // brojevi niti i handle-ova moraju da ostanu isti.
    set_config(0);
    CHECK(run_cycle(0));
    int threadsBase = thread_count();
    DWORD handlesBase = handle_count();

    test_cycles(threadsBase, handlesBase);
    test_start_failure(threadsBase, handlesBase);
    test_stop_under_load(true, STOP_LIMIT_MS);
    test_stop_under_load(false, STOP_LIMIT_STUCK_MS);

    CHECK(threads_settle(threadsBase));
    CHECK(handle_count() <= handlesBase + HANDLE_SLACK);
    net_cleanup();
}