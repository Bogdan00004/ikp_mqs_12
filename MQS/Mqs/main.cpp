// main.cpp servisa - pokretanje i gasenje.
// Svaki modul sa nitima ima isti oblik (start, wake, handles, destroy), pa main
// sve pokrece i gasi na isti nacin.
#include <stdio.h>
#include "buffer_pool.h"
#include "clients.h"
#include "config.h"
#include "net.h"
#include "ring_buffer.h"
#include "tk.h"
#include "workers.h"

ServiceConfig  g_cfg = {};
volatile LONG  g_shutdown = 0;
Ring* g_rq = NULL, * g_po = NULL, * g_jobs = NULL;

constexpr int MAX_WAIT_HANDLES = 64;

static bool start_service()
{
    if (!net_init()) {
        fprintf(stderr, "WinSock se nije pokrenuo.\n");
        return false;
    }
    if (!pool_init(POOL_BLOCKS)) {
        fprintf(stderr, "Nema memorije za pool blokova.\n");
        return false;
    }
    g_rq = ring_create((int)sizeof(Request), RING_INITIAL, RING_MAX);
    g_po = ring_create((int)sizeof(OutFrame), RING_INITIAL, RING_MAX);
    g_jobs = ring_create((int)sizeof(Job), RING_INITIAL, RING_MAX);
    if (g_rq == NULL || g_po == NULL || g_jobs == NULL) {
        fprintf(stderr, "Nema memorije za redove.\n");
        return false;
    }
    if (!clients_init())
        return false;
    if (!tk_start()) {
        fprintf(stderr, "Ne mogu da slusam procese na portu %d (port je zauzet?).\n", g_cfg.localPort);
        return false;
    }
    return true;
}

static void close_ring(Ring* r)
{
    if (r != NULL)
        ring_close(r);
}

// Moze da se pozove i kad pokretanje nije uspelo do kraja.
static void stop_service()
{
    InterlockedExchange(&g_shutdown, 1);
    clients_shutdown_all();
    close_ring(g_rq);
    close_ring(g_po);
    close_ring(g_jobs);
    tk_wake();

    HANDLE handles[MAX_WAIT_HANDLES] = {};
    int count = tk_handles(handles, MAX_WAIT_HANDLES);
    if (count > 0)
        WaitForMultipleObjects((DWORD)count, handles, TRUE, INFINITE);

    tk_destroy();
    clients_destroy();
    ring_destroy(g_rq, request_drop);
    ring_destroy(g_po, NULL);
    ring_destroy(g_jobs, job_drop);
    g_rq = g_po = g_jobs = NULL;
    pool_destroy();
    net_cleanup();
}

int main(int argc, char** argv)
{
    const char* error = NULL;
    if (!config_parse(argc, argv, &g_cfg, &error)) {
        fprintf(stderr, "Greska: %s\n\n%s", error, config_usage());
        return 1;
    }

    int exitCode = 0;
    if (start_service()) {
        printf("Servis %d slusa procese na portu %d. Enter za kraj.\n", g_cfg.serviceId, tk_local_port());
        getchar();
    }
    else {
        exitCode = 1;
    }

    stop_service();
    config_free(&g_cfg);
    return exitCode;
}