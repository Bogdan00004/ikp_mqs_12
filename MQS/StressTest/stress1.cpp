// stress1.cpp - stress test 1: propusnost servisa za razlicit broj poruka, velicinu, potvrdu i broj redova.
// Za svaki red se pokrecu poseban primalac i poseban posiljalac (TestApp), jer biblioteka za procese
// dozvoljava jednu vezu po procesu. Meri se od prvog SendMessage do poslednje isporuke; sa potvrdom
// do poslednjeg obavestenja DELIVERED.
#include "stress1.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "net.h"
#include "process.h"
#include "stress_stats.h"

constexpr int   MAX_LIST = 8;
constexpr int   MAX_QUEUES = 16;
constexpr int   MAX_RUNS = 9;
constexpr int   SERVICE_ID = 1;
constexpr int   READ_BUFFER = 4096;
constexpr DWORD START_TIMEOUT_MS = 15000;
constexpr DWORD STOP_TIMEOUT_MS = 15000;
constexpr const char* HOST = "127.0.0.1";

struct IntList {
    int values[MAX_LIST];
    int count;
};

namespace {
struct Options {
    char    binDir[MAX_PATH];
    char    workDir[MAX_PATH + 16];
    char    csvPath[MAX_PATH];
    int     port;
    int     runs;
    int     timeoutSec;                    // najduze trajanje jednog pokretanja
    int     serviceTimeoutMs;              // T
    IntList counts;
    IntList sizes;
    IntList acks;
    IntList queues;
};
}

//  opcije

static bool parse_int(const char* s, int lo, int hi, int* out)
{
    if (s == NULL || s[0] < '0' || s[0] > '9')
        return false;
    char* end = NULL;
    long long v = strtoll(s, &end, 10);
    if (*end != '\0' || v < lo || v > hi)
        return false;
    *out = (int)v;
    return true;
}

// "10,20,30" -> lista; svaki broj mora da bude izmedju lo i hi.
static bool parse_list(const char* s, int lo, int hi, IntList* out)
{
    out->count = 0;
    char text[128] = {};
    snprintf(text, sizeof(text), "%s", s);
    char* context = NULL;
    for (char* token = strtok_s(text, ",", &context); token != NULL; token = strtok_s(NULL, ",", &context)) {
        int v = 0;
        if (out->count >= MAX_LIST || !parse_int(token, lo, hi, &v))
            return false;
        out->values[out->count++] = v;
    }
    return out->count > 0;
}

static void set_list(IntList* list, int a, int b = -1, int c = -1)
{
    list->count = 0;
    list->values[list->count++] = a;
    if (b >= 0)
        list->values[list->count++] = b;
    if (c >= 0)
        list->values[list->count++] = c;
}

static const char* option_value(const char* arg, const char* name)
{
    size_t n = strlen(name);
    if (strncmp(arg, name, n) == 0 && arg[n] == '=')
        return arg + n + 1;
    return NULL;
}

static bool executable_dir(char* out, int cap)
{
    char me[MAX_PATH] = {};
    if (GetModuleFileNameA(NULL, me, sizeof(me)) == 0)
        return false;
    int cut = -1;
    for (int i = 0; me[i] != '\0'; ++i)
        if (me[i] == '\\' || me[i] == '/')
            cut = i;
    if (cut < 0 || cut >= cap)
        return false;
    memcpy(out, me, (size_t)cut);
    out[cut] = '\0';
    return true;
}

static int usage()
{
    fprintf(stderr,
        "Upotreba: StressTest stress1 [opcije]\n"
        "  poruke=10000,100000   poruka po redu\n"
        "  velicine=128,1024     velicina poruke u bajtovima\n"
        "  potvrde=0,1           0 = bez potvrde, 1 = sa potvrdom\n"
        "  redovi=1,4,16         broj redova (po jedan posiljalac i primalac po redu)\n"
        "  pokretanja=3          koliko puta se ponavlja svaka konfiguracija\n"
        "  port=6200             port servisa za procese\n"
        "  t=5000                T servisa u ms\n"
        "  rok=600               najduze trajanje jednog pokretanja u sekundama (do 3600)\n"
        "  bin=<folder>          folder sa Mqs.exe i TestApp.exe (podrazumevano folder ovog programa)\n"
        "  csv=<fajl>            pored ekrana upisuje i u fajl\n"
        "  brzo                  mala provera: 2000 poruka, 128 B, redovi 1 i 4, jedno pokretanje\n");
    return 1;
}

static bool parse_options(int argc, char** argv, Options* o)
{
    *o = {};
    o->port = 6200;
    o->runs = 3;
    o->timeoutSec = 600;
    o->serviceTimeoutMs = 5000;
    set_list(&o->counts, 10000, 100000);
    set_list(&o->sizes, 128, 1024);
    set_list(&o->acks, 0, 1);
    set_list(&o->queues, 1, 4, 16);
    if (!executable_dir(o->binDir, sizeof(o->binDir)))
        return false;

    for (int i = 1; i < argc; ++i) {
        const char* v = NULL;
        bool ok = false;
        if (strcmp(argv[i], "brzo") == 0) {
            set_list(&o->counts, 2000);
            set_list(&o->sizes, 128);
            set_list(&o->queues, 1, 4);
            o->runs = 1;
            ok = true;
        }
        else if ((v = option_value(argv[i], "poruke")) != NULL) {
            ok = parse_list(v, 1, 1000000, &o->counts);
        }
        else if ((v = option_value(argv[i], "velicine")) != NULL) {
            ok = parse_list(v, 0, MAX_MESSAGE_SIZE, &o->sizes);
        }
        else if ((v = option_value(argv[i], "potvrde")) != NULL) {
            ok = parse_list(v, 0, 1, &o->acks);
        }
        else if ((v = option_value(argv[i], "redovi")) != NULL) {
            ok = parse_list(v, 1, MAX_QUEUES, &o->queues);
        }
        else if ((v = option_value(argv[i], "pokretanja")) != NULL) {
            ok = parse_int(v, 1, MAX_RUNS, &o->runs);
        }
        else if ((v = option_value(argv[i], "port")) != NULL) {
            ok = parse_int(v, 1, 64000, &o->port);
        }
        else if ((v = option_value(argv[i], "t")) != NULL) {
            ok = parse_int(v, 1, 3600000, &o->serviceTimeoutMs);
        }
        else if ((v = option_value(argv[i], "rok")) != NULL) {
            ok = parse_int(v, 1, 3600, &o->timeoutSec);
        }
        else if ((v = option_value(argv[i], "bin")) != NULL) {
            ok = snprintf(o->binDir, sizeof(o->binDir), "%s", v) < (int)sizeof(o->binDir);
        }
        else if ((v = option_value(argv[i], "csv")) != NULL) {
            ok = snprintf(o->csvPath, sizeof(o->csvPath), "%s", v) < (int)sizeof(o->csvPath);
        }
        if (!ok)
            return false;
    }

    char temp[MAX_PATH] = {};
    DWORD n = GetTempPathA(sizeof(temp), temp);
    if (n == 0 || n >= sizeof(temp))
        return false;
    snprintf(o->workDir, sizeof(o->workDir), "%smqs_stress", temp);
    CreateDirectoryA(o->workDir, NULL);
    return true;
}

//  jedno pokretanje

namespace {
struct RunState {
    ChildProcess service;
    ChildProcess receivers[MAX_QUEUES];
    ChildProcess senders[MAX_QUEUES];
    int          receiverCount;
    int          senderCount;
    bool         serviceStarted;
};
}

static void output_path(const Options& o, const char* role, int queue, char* out, int cap)
{
    snprintf(out, (size_t)cap, "%s\\%s%d.txt", o.workDir, role, queue);
}

static void fail(RunMetrics* m, const char* reason)
{
    m->valid = false;
    snprintf(m->reason, sizeof(m->reason), "%s", reason);
}

// Gasi sve sto je ostalo i servis pri kraju; vraca izlazni kod servisa ili -1.
static int finish_run(RunState* st)
{
    for (int i = 0; i < st->receiverCount; ++i) {
        if (!child_wait(st->receivers[i], 0, NULL))
            child_kill(&st->receivers[i]);
        child_release(&st->receivers[i]);
    }
    for (int i = 0; i < st->senderCount; ++i) {
        if (!child_wait(st->senders[i], 0, NULL))
            child_kill(&st->senders[i]);
        child_release(&st->senders[i]);
    }
    st->receiverCount = st->senderCount = 0;

    DWORD code = (DWORD)-1;
    if (st->serviceStarted) {
        child_send_enter(&st->service);
        if (!child_wait(st->service, STOP_TIMEOUT_MS, &code)) {
            child_kill(&st->service);
            code = (DWORD)-1;
        }
        child_release(&st->service);
        st->serviceStarted = false;
    }
    return (int)code;
}

static bool wait_for_port(int port, const ChildProcess& service, DWORD timeoutMs)
{
    DWORD start = GetTickCount();
    while (GetTickCount() - start < timeoutMs) {
        SOCKET s = net_connect(HOST, port);
        if (s != INVALID_SOCKET) {
            closesocket(s);
            return true;
        }
        if (child_wait(service, 0, NULL))              // servis se zavrsio, nece slusati
            return false;
        Sleep(50);
    }
    return false;
}

static bool wait_ready(const char* path, const ChildProcess& receiver, DWORD timeoutMs)
{
    char text[READ_BUFFER] = {};
    DWORD start = GetTickCount();
    while (GetTickCount() - start < timeoutMs) {
        if (read_text_file(path, text, sizeof(text)) && strstr(text, "RECEIVER spreman") != NULL)
            return true;
        if (child_wait(receiver, 0, NULL))             // zavrsio se pre pretplate
            return false;
        Sleep(20);
    }
    return false;
}

static void collect(const Options& o, const StressConfig& c, RunMetrics* m)
{
    SenderOutput senders[MAX_QUEUES] = {};
    ReceiverOutput receivers[MAX_QUEUES] = {};
    for (int q = 0; q < c.queues; ++q) {
        char path[MAX_PATH + 64] = {};
        char text[READ_BUFFER] = {};
        output_path(o, "stress_s", q + 1, path, sizeof(path));
        if (!read_text_file(path, text, sizeof(text)) || !stress_parse_sender(text, &senders[q])) {
            fail(m, "izlaz posiljaoca nije ispravan");
            return;
        }
        output_path(o, "stress_r", q + 1, path, sizeof(path));
        if (!read_text_file(path, text, sizeof(text)) || !stress_parse_receiver(text, &receivers[q])) {
            fail(m, "izlaz primaoca nije ispravan");
            return;
        }
    }
    stress_evaluate(senders, receivers, c.queues, c.perQueue, c.needAck, m);
}

static void run_once(const Options& o, const StressConfig& c, RunMetrics* m)
{
    *m = {};
    RunState st = {};
    char exe[MAX_PATH + 16] = {};
    char command[1024] = {};
    char path[MAX_PATH + 64] = {};

    snprintf(exe, sizeof(exe), "%s\\Mqs.exe", o.binDir);
    int n = snprintf(command, sizeof(command), "\"%s\" %d %d %d %d -", exe, SERVICE_ID, o.serviceTimeoutMs, o.port,
        o.port + 1000);
    for (int q = 1; q <= c.queues; ++q)
        n += snprintf(command + n, sizeof(command) - (size_t)n, " %d", q);
    output_path(o, "stress_service", 0, path, sizeof(path));
    if (!child_start(&st.service, command, path, true)) {
        fail(m, "ne mogu da pokrenem Mqs.exe");
        return;
    }
    st.serviceStarted = true;
    if (!wait_for_port(o.port, st.service, START_TIMEOUT_MS)) {
        fail(m, "servis ne slusa na zadatom portu");
        finish_run(&st);
        return;
    }

    snprintf(exe, sizeof(exe), "%s\\TestApp.exe", o.binDir);
    for (int q = 1; q <= c.queues; ++q) {
        snprintf(command, sizeof(command), "\"%s\" receiver %d %d ocekivano=%d mirovanje=%d ukupno=%d", exe, o.port, q,
            c.perQueue, o.timeoutSec, o.timeoutSec);
        output_path(o, "stress_r", q, path, sizeof(path));
        if (!child_start(&st.receivers[st.receiverCount], command, path, false)) {
            fail(m, "ne mogu da pokrenem TestApp.exe (receiver)");
            finish_run(&st);
            return;
        }
        ++st.receiverCount;
    }
    for (int q = 1; q <= c.queues; ++q) {
        output_path(o, "stress_r", q, path, sizeof(path));
        if (!wait_ready(path, st.receivers[q - 1], START_TIMEOUT_MS)) {
            fail(m, "primalac se nije pretplatio");
            finish_run(&st);
            return;
        }
    }

    ProcessStats before = {};
    process_stats(st.service, &before);

    int waitMs = o.timeoutSec * 1000;
    for (int q = 1; q <= c.queues; ++q) {
        snprintf(command, sizeof(command), "\"%s\" sender %d %d %d %d %d 1 cekanje=%d pritisak=1", exe, o.port, q,
            c.perQueue, c.size, c.needAck ? 1 : 0, waitMs);
        output_path(o, "stress_s", q, path, sizeof(path));
        if (!child_start(&st.senders[st.senderCount], command, path, false)) {
            fail(m, "ne mogu da pokrenem TestApp.exe (sender)");
            finish_run(&st);
            return;
        }
        ++st.senderCount;
    }

    DWORD started = GetTickCount();
    bool finished = true;
    for (int q = 0; q < c.queues && finished; ++q) {
        DWORD used = GetTickCount() - started;
        DWORD left = used >= (DWORD)waitMs ? 0 : (DWORD)waitMs - used;
        DWORD code = 0;
        finished = child_wait(st.senders[q], left, &code) && code == 0;
        if (!finished && code != 0)
            fail(m, "TestApp sender je zavrsio sa greskom");
    }
    for (int q = 0; q < c.queues && finished; ++q) {
        DWORD used = GetTickCount() - started;
        DWORD left = used >= (DWORD)waitMs ? 0 : (DWORD)waitMs - used;
        DWORD code = 0;
        finished = child_wait(st.receivers[q], left, &code) && code == 0;
        if (!finished && code != 0)
            fail(m, "TestApp receiver je zavrsio sa greskom");
    }
    if (!finished && m->reason[0] == '\0')
        fail(m, "istekao je najduzi dozvoljeni rok");

    ProcessStats after = {};
    process_stats(st.service, &after);
    int serviceExit = finish_run(&st);
    if (!finished)
        return;

    collect(o, c, m);
    if (m->valid && serviceExit != 0)
        fail(m, "servis nije zavrsio uredno");
    m->mqsCpuMs = after.cpuMs - before.cpuMs;
    m->mqsPrivateBytes = after.privateBytes;
    m->mqsThreads = after.threads;
    m->mqsHandles = after.handles;
}

//  ceo test

static void print_row(FILE* csv, const char* line)
{
    printf("%s\n", line);
    fflush(stdout);
    if (csv != NULL) {
        fprintf(csv, "%s\n", line);
        fflush(csv);
    }
}

int stress1_run(int argc, char** argv)
{
    Options o = {};
    if (!parse_options(argc, argv, &o))
        return usage();
    if (!net_init()) {
        fprintf(stderr, "Greska: WinSock nije dostupan\n");
        return 2;
    }

    FILE* csv = NULL;
    if (o.csvPath[0] != '\0') {
        csv = fopen(o.csvPath, "w");
        if (csv == NULL) {
            fprintf(stderr, "Greska: ne mogu da otvorim %s\n", o.csvPath);
            net_cleanup();
            return 2;
        }
    }

    char line[512] = {};
    stress_csv_header(line, sizeof(line));
    print_row(csv, line);

    int configs = o.counts.count * o.sizes.count * o.acks.count * o.queues.count;
    int index = 0;
    int invalidConfigs = 0;
    for (int ci = 0; ci < o.counts.count; ++ci)
        for (int si = 0; si < o.sizes.count; ++si)
            for (int ai = 0; ai < o.acks.count; ++ai)
                for (int qi = 0; qi < o.queues.count; ++qi) {
                    StressConfig c = {};
                    c.perQueue = o.counts.values[ci];
                    c.size = o.sizes.values[si];
                    c.needAck = o.acks.values[ai] == 1;
                    c.queues = o.queues.values[qi];
                    ++index;

                    RunMetrics runs[MAX_RUNS] = {};
                    for (int r = 0; r < o.runs; ++r) {
                        run_once(o, c, &runs[r]);
                        if (runs[r].valid)
                            fprintf(stderr, "[%d/%d] poruka=%d velicina=%d potvrda=%d redova=%d pokretanje %d/%d: %.0f poruka/s (%.0f ms)\n",
                                index, configs, c.perQueue, c.size, c.needAck ? 1 : 0, c.queues, r + 1, o.runs,
                                runs[r].perSecond, runs[r].seconds * 1000.0);
                        else
                            fprintf(stderr, "[%d/%d] poruka=%d velicina=%d potvrda=%d redova=%d pokretanje %d/%d: NEVAZECE (%s)\n",
                                index, configs, c.perQueue, c.size, c.needAck ? 1 : 0, c.queues, r + 1, o.runs,
                                runs[r].reason);
                    }
                    StressSummary summary = {};
                    stress_summarize(c, runs, o.runs, &summary);
                    if (summary.validRuns == 0)
                        ++invalidConfigs;
                    stress_csv_row(c, summary, line, sizeof(line));
                    print_row(csv, line);
                }

    if (csv != NULL)
        fclose(csv);
    net_cleanup();
    if (invalidConfigs > 0)
        fprintf(stderr, "Konfiguracija bez ijednog vazeceg pokretanja: %d\n", invalidConfigs);
    return invalidConfigs == 0 ? 0 : 3;
}