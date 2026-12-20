// stress2.cpp - stress test 2: 10.000 poruka sa potvrdom u red koji niko ne cita (T = 1 s).
// Cetiri varijante: lokalni i udaljeni red, bez pretplatnika i sa pretplatnikom koji se zaglavi na
// prvoj poruci. Sve poruke moraju da dobiju FAILED i da zavrse u DLQ, a nekoliko ponovo poslatih
// opet u DLQ. Dok test traje, meri se memorija, broj niti i broj handle-ova servisa.
#include "stress2.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "mqs_types.h"
#include "net.h"
#include "process.h"
#include "stress2_stats.h"

constexpr int   LOCAL_QUEUE = 1;
constexpr int   REMOTE_QUEUE = 10;
constexpr int   READ_BUFFER = 4096;
constexpr int   MAX_MESSAGES = POOL_BLOCKS - 1;  // poruke ostaju u pool-u; ponovljenom slanju treba jos jedan blok
constexpr int   DEFAULT_OVERHEAD_MB = 16;        // sve van pool-a: redovi, mape, Pending, DLQ, stekovi
constexpr DWORD START_TIMEOUT_MS = 15000;
constexpr DWORD STOP_TIMEOUT_MS = 15000;
constexpr DWORD SAMPLE_MS = 100;
constexpr const char* HOST = "127.0.0.1";

struct Variant {
    const char* name;
    bool        remote;
    bool        reader;                          // pretplatnik postoji, ali se ne vraca iz poziva
};

static const Variant VARIANTS[] = {
    { "lokalni_bez_pretplatnika", false, false },
    { "lokalni_ne_cita", false, true },
    { "udaljeni_bez_pretplatnika", true, false },
    { "udaljeni_ne_cita", true, true },
};
constexpr int VARIANT_COUNT = (int)(sizeof(VARIANTS) / sizeof(VARIANTS[0]));

namespace {
struct Options {
    char binDir[MAX_PATH];
    char workDir[MAX_PATH + 16];
    char csvPath[MAX_PATH];
    int  port;                                   // servis 1; servis 2 je na port+1, a veza na port+1000
    int  messages;
    int  size;
    int  timeoutMs;
    int  resend;
    int  overheadMb;
    int  variant;                                // 0: sve
};
}

//  opcije

static bool parse_int(const char* s, int lo, int hi, int* out)
{
    if (s[0] < '0' || s[0] > '9')
        return false;
    char* end = NULL;
    long long v = strtoll(s, &end, 10);
    if (*end != '\0' || v < lo || v > hi)
        return false;
    *out = (int)v;
    return true;
}

static const char* option_value(const char* arg, const char* name)
{
    size_t n = strlen(name);
    return strncmp(arg, name, n) == 0 && arg[n] == '=' ? arg + n + 1 : NULL;
}

static int usage()
{
    fprintf(stderr,
        "Upotreba: StressTest stress2 [opcije]\n"
        "  poruke=10000      broj poruka (najvise %d, koliko staje u pool)\n"
        "  velicina=1024     velicina poruke u bajtovima\n"
        "  t=1000            T servisa u ms\n"
        "  ponovo=10         koliko poruka iz DLQ-a se salje ponovo\n"
        "  varijanta=0       0 = sve, 1 i 2 = lokalni red bez pretplatnika i sa onim koji ne cita, 3 i 4 = udaljeni\n"
        "  dodatak=%d        dozvoljena memorija servisa preko velicine pool-a, u MB\n"
        "  port=6500         port servisa 1; servis 2 koristi sledeci, a veza port+1000\n"
        "  bin=<folder>      folder sa Mqs.exe i TestApp.exe (podrazumevano folder ovog programa)\n"
        "  csv=<fajl>        pored ekrana upisuje i u fajl\n", MAX_MESSAGES, DEFAULT_OVERHEAD_MB);
    return 1;
}

static bool executable_dir(char* out, int cap)
{
    DWORD n = GetModuleFileNameA(NULL, out, (DWORD)cap);
    if (n == 0 || n >= (DWORD)cap)
        return false;
    char* cut = strrchr(out, '\\');
    if (cut == NULL)
        return false;
    *cut = '\0';
    return true;
}

static bool parse_options(int argc, char** argv, Options* o)
{
    *o = {};
    o->port = 6500;
    o->messages = 10000;
    o->size = MAX_MESSAGE_SIZE;
    o->timeoutMs = 1000;
    o->resend = 10;
    o->overheadMb = DEFAULT_OVERHEAD_MB;
    if (!executable_dir(o->binDir, sizeof(o->binDir)))
        return false;

    for (int i = 1; i < argc; ++i) {
        const char* v = NULL;
        bool ok = false;
        if ((v = option_value(argv[i], "poruke")) != NULL)
            ok = parse_int(v, 1, MAX_MESSAGES, &o->messages);
        else if ((v = option_value(argv[i], "velicina")) != NULL)
            ok = parse_int(v, 0, MAX_MESSAGE_SIZE, &o->size);
        else if ((v = option_value(argv[i], "t")) != NULL)
            ok = parse_int(v, 100, 60000, &o->timeoutMs);
        else if ((v = option_value(argv[i], "ponovo")) != NULL)
            ok = parse_int(v, 0, MAX_MESSAGES, &o->resend);
        else if ((v = option_value(argv[i], "varijanta")) != NULL)
            ok = parse_int(v, 0, VARIANT_COUNT, &o->variant);
        else if ((v = option_value(argv[i], "dodatak")) != NULL)
            ok = parse_int(v, 1, 1024, &o->overheadMb);
        else if ((v = option_value(argv[i], "port")) != NULL)
            ok = parse_int(v, 1, 64000, &o->port);
        else if ((v = option_value(argv[i], "bin")) != NULL)
            ok = snprintf(o->binDir, sizeof(o->binDir), "%s", v) < (int)sizeof(o->binDir);
        else if ((v = option_value(argv[i], "csv")) != NULL)
            ok = snprintf(o->csvPath, sizeof(o->csvPath), "%s", v) < (int)sizeof(o->csvPath);
        if (!ok)
            return false;
    }
    if (o->resend > o->messages)
        return false;

    char temp[MAX_PATH] = {};
    DWORD n = GetTempPathA(sizeof(temp), temp);
    if (n == 0 || n >= sizeof(temp))
        return false;
    snprintf(o->workDir, sizeof(o->workDir), "%smqs_stress", temp);
    CreateDirectoryA(o->workDir, NULL);
    return true;
}

//  jedna varijanta

namespace {
struct RunState {
    ChildProcess services[STRESS2_SERVICES];
    ChildProcess receiver;
    ChildProcess sender;
    bool         serviceStarted[STRESS2_SERVICES];
    bool         receiverStarted;
    bool         senderStarted;
};
}

static bool fail(Stress2Result* r, const char* reason)
{
    r->valid = false;
    snprintf(r->reason, sizeof(r->reason), "%s", reason);
    return false;
}

static void output_path(const Options& o, const char* name, char* out, int cap)
{
    snprintf(out, (size_t)cap, "%s\\stress2_%s.txt", o.workDir, name);
}

// Ceka da se tekst pojavi u izlazu procesa; false ako se proces pre toga zavrsi ili istekne rok.
static bool wait_text(const Options& o, const char* name, const ChildProcess& child, const char* text)
{
    char path[MAX_PATH + 64] = {};
    char content[READ_BUFFER] = {};
    output_path(o, name, path, sizeof(path));
    DWORD start = GetTickCount();
    while (GetTickCount() - start < START_TIMEOUT_MS) {
        if (read_text_file(path, content, sizeof(content)) && strstr(content, text) != NULL)
            return true;
        if (child_wait(child, 20, NULL))
            return false;
    }
    return false;
}

// Servis je spreman kad prihvati vezu.
static bool wait_port(int port, const ChildProcess& service)
{
    DWORD start = GetTickCount();
    while (GetTickCount() - start < START_TIMEOUT_MS) {
        SOCKET s = net_connect(HOST, port);
        if (s != INVALID_SOCKET) {
            closesocket(s);
            return true;
        }
        if (child_wait(service, 50, NULL))
            return false;
    }
    return false;
}

static bool start_service(const Options& o, RunState* st, int index)
{
    char command[1024] = {};
    char path[MAX_PATH + 64] = {};
    int port = o.port + index;
    snprintf(command, sizeof(command), "\"%s\\Mqs.exe\" %d %d %d %d %s %d", o.binDir, index + 1, o.timeoutMs, port,
        o.port + 1000, index == 0 ? "-" : HOST, index == 0 ? LOCAL_QUEUE : REMOTE_QUEUE);
    output_path(o, index == 0 ? "servis1" : "servis2", path, sizeof(path));
    if (!child_start(&st->services[index], command, path, true))
        return false;
    st->serviceStarted[index] = true;
    return wait_port(port, st->services[index]);
}

static bool start_testapp(const Options& o, ChildProcess* child, const char* name, const char* arguments)
{
    char command[1024] = {};
    char path[MAX_PATH + 64] = {};
    snprintf(command, sizeof(command), "\"%s\\TestApp.exe\" %s", o.binDir, arguments);
    output_path(o, name, path, sizeof(path));
    return child_start(child, command, path, false);
}

// Servisi, veza izmedju njih i pretplatnik, pre nego sto posiljalac krene.
static bool prepare(const Options& o, const Variant& v, RunState* st, Stress2Result* r)
{
    if (!start_service(o, st, 0))
        return fail(r, "servis 1 se nije pokrenuo (zauzet port?)");
    if (v.remote) {
        if (!start_service(o, st, 1))
            return fail(r, "servis 2 se nije pokrenuo (zauzet port?)");
        if (!wait_text(o, "servis1", st->services[0], "Veza sa servisom 2 je uspostavljena"))
            return fail(r, "veza izmedju servisa nije uspostavljena");
    }
    if (v.reader) {
        char arguments[128] = {};
        snprintf(arguments, sizeof(arguments), "receiver %d %d blok ukupno=3600", v.remote ? o.port + 1 : o.port,
            v.remote ? REMOTE_QUEUE : LOCAL_QUEUE);
        if (!start_testapp(o, &st->receiver, "primalac", arguments))
            return fail(r, "ne mogu da pokrenem TestApp.exe (receiver)");
        st->receiverStarted = true;
        if (!wait_text(o, "primalac", st->receiver, "RECEIVER spreman"))
            return fail(r, "primalac se nije pretplatio");
    }
    return true;
}

static void sample(const RunState& st, Stress2Result* r, bool first)
{
    for (int i = 0; i < STRESS2_SERVICES; ++i) {
        ProcessStats now = {};
        if (!st.serviceStarted[i] || !process_stats(st.services[i], &now))
            continue;
        ServiceUsage& u = r->services[i];
        if (first) {
            u.used = true;
            u.privateBefore = now.privateBytes;
            u.threadsBefore = now.threads;
            u.handlesBefore = now.handles;
            u.cpuMs = -now.cpuMs;                // na kraju se dodaje ukupno vreme
        }
        if (now.privateBytes > u.privateMax)
            u.privateMax = now.privateBytes;
        if (now.threads > u.threadsMax)
            u.threadsMax = now.threads;
        if (now.handles > u.handlesMax)
            u.handlesMax = now.handles;
    }
}

static void add_cpu(const RunState& st, Stress2Result* r)
{
    for (int i = 0; i < STRESS2_SERVICES; ++i) {
        ProcessStats now = {};
        if (st.serviceStarted[i] && process_stats(st.services[i], &now))
            r->services[i].cpuMs += now.cpuMs;
    }
}

// Opterecenje i merenje. Posiljalac sam ceka obavestenja, cita DLQ i radi Resend, jer DLQ pripada
// njegovoj vezi.
static bool run_load(const Options& o, const Variant& v, RunState* st, Stress2Result* r)
{
    int waitMs = 8 * o.timeoutMs + 30000;        // za svaki od dva kruga po 4*T, uz rezervu
    char arguments[256] = {};
    snprintf(arguments, sizeof(arguments), "sender %d %d %d %d 1 1 cekanje=%d dlq=%d", o.port,
        v.remote ? REMOTE_QUEUE : LOCAL_QUEUE, o.messages, o.size, waitMs, o.resend);

    sample(*st, r, true);
    if (!start_testapp(o, &st->sender, "posiljalac", arguments))
        return fail(r, "ne mogu da pokrenem TestApp.exe (sender)");
    st->senderStarted = true;

    DWORD code = 0;
    DWORD start = GetTickCount();
    DWORD limit = 2 * (DWORD)waitMs + 60000;
    while (!child_wait(st->sender, SAMPLE_MS, &code)) {
        sample(*st, r, false);
        if (GetTickCount() - start >= limit)
            return fail(r, "istekao je najduzi dozvoljeni rok");
    }
    add_cpu(*st, r);
    if (code != 0)
        return fail(r, "TestApp sender je zavrsio sa greskom");
    if (v.reader && !wait_text(o, "primalac", st->receiver, "RECEIVER blokiran"))
        return fail(r, "primalac nije dobio nijednu poruku");
    return true;
}

static void stop_child(ChildProcess* child)
{
    if (!child_wait(*child, 0, NULL))
        child_kill(child);
    child_release(child);
}

// Gasi sve procese; false ako se neki servis nije ugasio uredno.
static bool finish(RunState* st)
{
    if (st->senderStarted)
        stop_child(&st->sender);
    if (st->receiverStarted)
        stop_child(&st->receiver);
    bool clean = true;
    for (int i = STRESS2_SERVICES - 1; i >= 0; --i) {
        if (!st->serviceStarted[i])
            continue;
        DWORD code = 1;
        child_send_enter(&st->services[i]);
        if (!child_wait(st->services[i], STOP_TIMEOUT_MS, &code))
            child_kill(&st->services[i]);
        clean = clean && code == 0;
        child_release(&st->services[i]);
    }
    return clean;
}

static void run_variant(const Options& o, const Variant& v, const Stress2Config& c, Stress2Result* r)
{
    *r = {};
    RunState st = {};
    bool done = prepare(o, v, &st, r) && run_load(o, v, &st, r);
    bool clean = finish(&st);
    if (!done)
        return;

    char path[MAX_PATH + 64] = {};
    char text[READ_BUFFER] = {};
    output_path(o, "posiljalac", path, sizeof(path));
    if (!read_text_file(path, text, sizeof(text)) || !stress_parse_sender(text, &r->sender) ||
        !stress2_parse_dead(text, &r->dead)) {
        fail(r, "izlaz posiljaoca nije ispravan");
        return;
    }
    stress2_evaluate(c, r);
    if (r->valid && !clean)
        fail(r, "servis nije zavrsio uredno");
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

int stress2_run(int argc, char** argv)
{
    Options o = {};
    if (!parse_options(argc, argv, &o))
        return usage();
    if (!net_init()) {
        fprintf(stderr, "Greska: WinSock nije dostupan\n");
        return 2;
    }
    FILE* csv = NULL;
    if (o.csvPath[0] != '\0' && (csv = fopen(o.csvPath, "w")) == NULL) {
        fprintf(stderr, "Greska: ne mogu da otvorim %s\n", o.csvPath);
        net_cleanup();
        return 2;
    }

    char line[1024] = {};
    stress2_csv_header(line, sizeof(line));
    print_row(csv, line);

    int failed = 0;
    for (int i = 0; i < VARIANT_COUNT; ++i) {
        if (o.variant != 0 && o.variant != i + 1)
            continue;
        Stress2Config c = { VARIANTS[i].name, o.messages, o.size, o.timeoutMs, o.resend, 0 };
        c.privateLimit = (long long)POOL_BLOCKS * (long long)sizeof(MsgBlock) + o.overheadMb * 1024LL * 1024LL;
        Stress2Result r = {};
        run_variant(o, VARIANTS[i], c, &r);
        stress2_csv_row(c, r, line, sizeof(line));
        print_row(csv, line);
        fprintf(stderr, "[%d/%d] %s: %s%s\n", i + 1, VARIANT_COUNT, c.name, r.valid ? "PASS" : "FAIL ", r.reason);
        if (!r.valid)
            ++failed;
    }

    if (csv != NULL)
        fclose(csv);
    net_cleanup();
    return failed == 0 ? 0 : 3;
}
