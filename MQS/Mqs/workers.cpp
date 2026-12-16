// workers.cpp - radnici (thread pool)
#include <stdlib.h>
#include "workers.h"
#include "protocol.h"
#include "buffer_pool.h"
#include "ring_buffer.h"

static HANDLE     s_threads[WORKER_COUNT] = {};
static int        s_threadCount = 0;
static Ring* s_jobs = NULL;
static WorkerDeps s_deps = {};

//  red poslova

static void release_payload(const Job& j)
{
    if (j.kind == JOB_DEAD)
        dead_snapshot_release(j.dead);
}

void job_post(const Job& j)
{
    if (s_jobs == NULL || !ring_push(s_jobs, &j))
        release_payload(j);
}

void job_drop(void* item)
{
    release_payload(*(const Job*)item);
}

// poslovi

// Neuspelo slanje se ovde ne obradjuje: vezu koja ne radi zatvara TK kad na njoj
// naidje na gresku pri citanju.

static bool send_result_frame(Client* c, int reqType, int queueId, int messageId, int code)
{
    BodyResult b = { (uint32_t)reqType, (uint32_t)queueId, (uint32_t)messageId, (uint32_t)code };
    pack_result(&b);
    return s_deps.clientSend(c, F_RESULT, &b, sizeof(b), NULL, 0);
}

static void run_result(const Job& j)
{
    Client* c = s_deps.clientAcquire(j.connId);
    if (c == NULL)
        return;                                    // proces se vec odjavio
    send_result_frame(c, j.reqType, j.queueId, j.messageId, j.code);
    s_deps.clientRelease(c);
}

static void run_notify(const Job& j)
{
    Client* c = s_deps.clientAcquire(j.connId);
    if (c == NULL)
        return;
    BodyNotify b = { (uint32_t)j.queueId, (uint32_t)j.messageId, (uint32_t)j.code };
    pack_notify(&b);
    s_deps.clientSend(c, F_NOTIFY, &b, sizeof(b), NULL, 0);
    s_deps.clientRelease(c);
}

static void run_deliver(const Job& j)
{
    int connId = 0;
    int messageId = 0;
    MsgBlock* block = NULL;
    if (!s_deps.queueTake(j.queueId, &connId, &messageId, &block))
        return;                                    // nema pretplatnika, isporuka je u toku ili je red prazan

    bool sent = false;
    Client* c = s_deps.clientAcquire(connId);
    if (c != NULL) {
        BodyDeliver b = { (uint32_t)j.queueId, (uint32_t)messageId, (uint32_t)block->size };
        pack_deliver(&b);
        sent = s_deps.clientSend(c, F_DELIVER, &b, sizeof(b), block->data, (uint32_t)block->size);
        s_deps.clientRelease(c);
    }
    if (!sent)
        s_deps.queueFailed(j.queueId, messageId);  // poruka se vraca na pocetak reda
    block_release(block);
}

// Salje spisak u delovima od najvise DEAD_PART_SIZE poruka; prazan spisak je jedan prazan,
// poslednji deo. Ako se deo ne moze sastaviti, proces dobija RESULT sa greskom umesto da ceka.
static void send_dead_parts(Client* c, int queueId, const DeadSnapshot* snap)
{
    int sent = 0;
    do {
        int n = snap->count - sent;
        if (n > DEAD_PART_SIZE)
            n = DEAD_PART_SIZE;
        bool last = sent + n >= snap->count;

        char* body = NULL;
        uint32_t bodyLen = 0;
        if (!proto_build_dead_part(queueId, snap->items + sent, n, last, &body, &bodyLen)) {
            send_result_frame(c, REQ_GET_DEAD, queueId, 0, R_NO_BUFFER);
            return;
        }
        bool ok = s_deps.clientSend(c, F_DEAD_LETTERS, body, bodyLen, NULL, 0);
        free(body);
        if (!ok)
            return;
        sent += n;
    } while (sent < snap->count);
}

static void run_dead(const Job& j)
{
    if (j.dead == NULL)
        return;
    Client* c = s_deps.clientAcquire(j.connId);
    if (c != NULL) {
        send_dead_parts(c, j.queueId, j.dead);
        s_deps.clientRelease(c);
    }
    dead_snapshot_release(j.dead);                 // i kad procesa vise nema
}

static DWORD WINAPI worker_thread(LPVOID)
{
    Job job = {};
    while (ring_pop(s_jobs, &job)) {
        switch (job.kind) {
        case JOB_RESULT:  run_result(job);  break;
        case JOB_NOTIFY:  run_notify(job);  break;
        case JOB_DELIVER: run_deliver(job); break;
        case JOB_DEAD:    run_dead(job);    break;
        default:          break;
        }
    }
    return 0;
}

// upravljanje nitima

static void stop_threads()
{
    ring_close(s_jobs);
    if (s_threadCount > 0)
        WaitForMultipleObjects((DWORD)s_threadCount, s_threads, TRUE, INFINITE);
    workers_destroy();
}

bool workers_start(Ring* jobs, const WorkerDeps& deps)
{
    if (s_threadCount != 0 || jobs == NULL)
        return false;
    if (deps.clientAcquire == NULL || deps.clientRelease == NULL || deps.clientSend == NULL ||
        deps.queueTake == NULL || deps.queueFailed == NULL)
        return false;

    s_jobs = jobs;
    s_deps = deps;
    for (int i = 0; i < WORKER_COUNT; ++i) {
        HANDLE h = CreateThread(NULL, 0, worker_thread, NULL, 0, NULL);
        if (h == NULL) {
            stop_threads();
            return false;
        }
        s_threads[s_threadCount++] = h;
    }
    return true;
}

void workers_wake()
{
    if (s_jobs != NULL)
        ring_close(s_jobs);
}

int workers_handles(HANDLE* out, int max)
{
    int n = s_threadCount < max ? s_threadCount : max;
    for (int i = 0; i < n; ++i)
        out[i] = s_threads[i];
    return n;
}

void workers_destroy()
{
    for (int i = 0; i < s_threadCount; ++i)
        CloseHandle(s_threads[i]);
    s_threadCount = 0;
    s_jobs = NULL;
    s_deps = WorkerDeps();
}