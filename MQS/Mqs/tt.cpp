// tt.cpp - nit TT: prati rokove poruka koje cekaju potvrdu.
//
// Nit spava do prvog roka iz Pending-a ili dok je ne probudi dogadjaj (novi raniji rok ili
// gasenje), pa ne trosi procesor dok nema posla. Istekle rokove obradjuje u paketima:
// ponovno slanje ide u PO za TS, a poruka koja je potrosila sva slanja ide u DLQ i
// posiljalac dobija obavestenje FAILED. Nijedna akcija se ne radi pod kriticnom sekcijom.
#include "tt.h"
#include "buffer_pool.h"
#include "dlq.h"
#include "pending.h"
#include "protocol.h"
#include "ring_buffer.h"
#include "workers.h"

constexpr int       TT_BATCH = 64;                 // najvise akcija iz jednog poziva pending_expire
constexpr ULONGLONG TT_MAX_WAIT_MS = 0x7FFFFFFF;   // ispod INFINITE, da cekanje ima granicu

static HANDLE s_thread = NULL;

static bool shutting_down()
{
    return InterlockedCompareExchange(&g_shutdown, 0, 0) != 0;
}

// Ponovno slanje poruke ka udaljenom redu. Referenca iz akcije prelazi na TS; ako PO
// vise ne prima okvire (gasenje), blok se odmah oslobadja.
static void post_resend(const PendingAction& a)
{
    OutFrame f = {};
    f.type = OUT_MSG;
    f.queueId = a.key.queueId;
    f.messageId = a.key.messageId;
    f.senderServiceId = g_cfg.serviceId;
    f.senderConnId = a.key.connId;
    f.needAck = true;
    f.sendNo = a.sendNo;
    f.block = a.block;
    if (g_po == NULL || !ring_push(g_po, &f))
        block_release(a.block);
}

// Poslednji rok je istekao: poruka ide u DLQ, a posiljalac saznaje da nije isporucena.
// DLQ uzima svoju referencu, pa se referenca iz akcije uvek oslobadja.
static void move_to_dlq(const PendingAction& a)
{
    dlq_add(a.key.queueId, a.key.connId, a.key.messageId, a.block);
    block_release(a.block);

    Job j = {};
    j.kind = JOB_NOTIFY;
    j.connId = a.key.connId;
    j.queueId = a.key.queueId;
    j.messageId = a.key.messageId;
    j.code = N_FAILED;
    job_post(j);
}

// Koliko nit sme da spava: do prvog roka, ili bez roka kad nista ne ceka potvrdu.
static DWORD wait_time()
{
    ULONGLONG next = pending_next_deadline();
    if (next == 0)
        return INFINITE;
    ULONGLONG now = GetTickCount64();
    if (next <= now)
        return 0;
    ULONGLONG left = next - now;
    return (DWORD)(left < TT_MAX_WAIT_MS ? left : TT_MAX_WAIT_MS);
}

static DWORD WINAPI tt_thread(LPVOID)
{
    HANDLE ev = pending_timer_event();
    PendingAction actions[TT_BATCH];
    while (!shutting_down()) {
        DWORD ms = wait_time();
        if (ms != 0)
            WaitForSingleObject(ev, ms);
        if (shutting_down())
            break;

        // Svaka akcija nosi referencu na blok, pa se ceo paket obradi i kad gasenje
        // pocne usred njega.
        int n = 0;
        do {
            n = pending_expire(actions, TT_BATCH);
            for (int i = 0; i < n; ++i) {
                if (actions[i].kind == PA_RESEND)
                    post_resend(actions[i]);
                else
                    move_to_dlq(actions[i]);
            }
        } while (n == TT_BATCH && !shutting_down());
    }
    return 0;
}

//  upravljanje niti

bool tt_start()
{
    if (s_thread != NULL || pending_timer_event() == NULL)
        return false;
    s_thread = CreateThread(NULL, 0, tt_thread, NULL, 0, NULL);
    return s_thread != NULL;
}

void tt_wake()
{
    HANDLE ev = pending_timer_event();
    if (ev != NULL)
        SetEvent(ev);
}

int tt_handles(HANDLE* out, int max)
{
    if (s_thread == NULL || max < 1)
        return 0;
    out[0] = s_thread;
    return 1;
}

void tt_destroy()
{
    if (s_thread != NULL) {
        CloseHandle(s_thread);
        s_thread = NULL;
    }
}
