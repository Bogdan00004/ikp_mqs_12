// service.cpp - pokretanje i gasenje svih modula servisa
// Svaki modul sa nitima ima isti oblik (start, wake, handles, destroy), pa se svi
// pokrecu i gase na isti nacin.
#include "service.h"
#include "buffer_pool.h"
#include "clients.h"
#include "dlq.h"
#include "link.h"
#include "net.h"
#include "pending.h"
#include "queues.h"
#include "remote_queues.h"
#include "ring_buffer.h"
#include "td.h"
#include "tk.h"
#include "tt.h"
#include "workers.h"

ServiceConfig  g_cfg = {};
volatile LONG  g_shutdown = 0;
Ring* g_rq = NULL, * g_po = NULL, * g_jobs = NULL;

constexpr int   MAX_WAIT_HANDLES = 64;
constexpr DWORD SHUTDOWN_WAIT_MS = 30000;

static bool s_active = false;

static void close_ring(Ring* r)
{
    if (r != NULL)
        ring_close(r);
}

// Okvir koji je ostao u PO drzi jednu referencu na blok poruke.
static void outframe_drop(void* item)
{
    OutFrame* f = (OutFrame*)item;
    if (f->type == OUT_MSG && f->block != NULL)
        block_release(f->block);
}

// DLQ ne prima poruke procesa koji se odjavio.
static bool client_exists(int connId)
{
    Client* c = clients_acquire(connId);
    if (c == NULL)
        return false;
    clients_release(c);
    return true;
}

static WorkerDeps worker_deps()
{
    WorkerDeps d = {};
    d.clientAcquire = clients_acquire;
    d.clientRelease = clients_release;
    d.clientSend = client_send;
    d.queueTake = queue_take_for_delivery;
    d.queueFailed = queue_delivery_failed;
    return d;
}

static bool fail(const char** error, const char* text)
{
    service_stop();
    *error = text;
    return false;
}

bool service_start(int poolBlocks, const char** error)
{
    const char* ignored = NULL;
    if (error == NULL)
        error = &ignored;

    if (s_active) {
        *error = "servis je vec pokrenut";
        return false;
    }
    if (poolBlocks < 1) {
        *error = "broj blokova u poolu mora biti pozitivan";
        return false;
    }

    s_active = true;
    InterlockedExchange(&g_shutdown, 0);

    if (!net_init())
        return fail(error, "WinSock se nije pokrenuo");
    if (!pool_init(poolBlocks))
        return fail(error, "nema memorije za pool blokova");
    if (!queues_init(g_cfg.queueIds, g_cfg.queueCount))
        return fail(error, "lokalni redovi nisu napravljeni (nema memorije ili se ID ponavlja)");
    if (!remote_init())
        return fail(error, "nema memorije za spisak udaljenih redova");
    if (!pending_init())
        return fail(error, "nema memorije za poruke koje cekaju potvrdu");
    if (!dlq_init(client_exists))
        return fail(error, "nema memorije za neisporucene poruke");

    g_rq = ring_create((int)sizeof(Request), RING_INITIAL, RING_MAX);
    g_po = ring_create((int)sizeof(OutFrame), RING_INITIAL, RING_MAX);
    g_jobs = ring_create((int)sizeof(Job), RING_INITIAL, RING_MAX);
    if (g_rq == NULL || g_po == NULL || g_jobs == NULL)
        return fail(error, "nema memorije za redove");

    if (!clients_init())
        return fail(error, "nema memorije za tabelu procesa");
    if (!workers_start(g_jobs, worker_deps()))
        return fail(error, "radnici se nisu pokrenuli");
    if (!td_start())
        return fail(error, "nit TD se nije pokrenula");
    if (!tt_start())
        return fail(error, "nit TT se nije pokrenula");
    if (!link_start())
        return fail(error, "veza izmedju servisa se nije pokrenula (port veze je zauzet?)");
    if (!tk_start())
        return fail(error, "ne mogu da slusam procese na zadatom portu (zauzet je?)");
    return true;
}

static int collect_handles(HANDLE* out, int max)
{
    int n = 0;
    n += tk_handles(out + n, max - n);
    n += td_handles(out + n, max - n);
    n += tt_handles(out + n, max - n);
    n += link_handles(out + n, max - n);
    n += workers_handles(out + n, max - n);
    return n;
}

bool service_stop()
{
    if (!s_active)
        return true;
    s_active = false;

    // Svaka nit mora da primeti gasenje: prekida se cekanje na soketima i u redovima.
    InterlockedExchange(&g_shutdown, 1);
    clients_shutdown_all();
    link_wake();
    close_ring(g_rq);
    close_ring(g_po);
    close_ring(g_jobs);
    tt_wake();
    td_wake();
    workers_wake();
    tk_wake();

    HANDLE handles[MAX_WAIT_HANDLES] = {};
    int count = collect_handles(handles, MAX_WAIT_HANDLES);
    if (count > 0 && WaitForMultipleObjects((DWORD)count, handles, TRUE, SHUTDOWN_WAIT_MS) != WAIT_OBJECT_0)
        return false;

    tk_destroy();
    link_destroy();
    tt_destroy();
    td_destroy();
    workers_destroy();
    clients_destroy();
    ring_destroy(g_rq, request_drop);
    ring_destroy(g_po, outframe_drop);
    ring_destroy(g_jobs, job_drop);
    g_rq = g_po = g_jobs = NULL;
    pending_destroy();
    dlq_destroy();
    queues_destroy();
    remote_destroy();
    pool_destroy();
    net_cleanup();
    return true;
}