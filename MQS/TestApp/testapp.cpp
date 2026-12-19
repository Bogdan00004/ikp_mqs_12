// testapp.cpp - komande probne aplikacije za procese
#include "testapp.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "mqs_client.h"

constexpr const char* SERVICE_HOST = "127.0.0.1";
constexpr int         MAX_SEND_COUNT = 1000000;
constexpr int         MAX_SEND_SIZE = 1000000;     // vece od MAX_MESSAGE_SIZE, da se vidi R_TOO_BIG
constexpr int         MAX_TRACKED_ID = 1 << 20;
constexpr int         DEFAULT_WAIT_MS = 30000;     // duze od svih pokusaja slanja jedne poruke
constexpr int         DEFAULT_IDLE_MS = 3000;
constexpr int         DEFAULT_TOTAL_MS = 120000;
constexpr DWORD       GRACE_MS = 300;              // posle poslednje ocekivane poruke ceka se na eventualne vishkove
constexpr DWORD       NO_LATENCY = 0xFFFFFFFF;

// Mikrosekunde sa sata visoke rezolucije; isti sat vide svi procesi na racunaru, pa se vremena
// posiljalaca i primalaca mogu uporedjivati.
static long long now_us()
{
    LARGE_INTEGER freq = {};
    LARGE_INTEGER counter = {};
    QueryPerformanceFrequency(&freq);
    QueryPerformanceCounter(&counter);
    return (counter.QuadPart / freq.QuadPart) * 1000000LL + (counter.QuadPart % freq.QuadPart) * 1000000LL / freq.QuadPart;
}

//  sadrzaj poruke

void testapp_fill(char* p, int messageId, int size)
{
    for (int i = 0; i < size; ++i)
        p[i] = (char)(messageId + i * 7);
}

bool testapp_check(const char* p, int messageId, int size)
{
    for (int i = 0; i < size; ++i)
        if (p[i] != (char)(messageId + i * 7))
            return false;
    return true;
}

const char* testapp_code_name(int code)
{
    static const char* const names[RESULT_CODES] = {
        "ok", "unknown_queue", "too_big", "duplicate", "no_buffer", "not_found", "already_subscribed", "link_down"
    };
    if (code >= 0 && code < RESULT_CODES)
        return names[code];
    switch (code) {
    case MQS_ERR_CONNECTION: return "greska_veze";
    case MQS_ERR_TIMEOUT:    return "isteklo";
    case MQS_ERR_ARGUMENT:   return "neispravno";
    }
    return "nepoznato";
}

//  sender

// Stanje koje deli glavna nit i povratni poziv za obavestenja.
static int            s_first = 0;
static int            s_count = 0;
static int            s_queue = 0;
static volatile LONG* s_notifySeen = NULL;     // po jedna oznaka za svaku poruku
static volatile LONG* s_sentTick = NULL;       // trenutak odgovora na SendMessage (uvecan za 1; 0: nije poslata)
static volatile LONG  s_delivered = 0;
static volatile LONG  s_failed = 0;
static volatile LONG  s_unexpected = 0;
static volatile LONG  s_minLatency = 0;        // NO_LATENCY dok nijedno nije izmereno
static volatile LONG64 s_lastNotifyUs = 0;     // trenutak poslednjeg ocekivanog obavestenja

static void on_notify(int queueId, int messageId, int status)
{
    int idx = messageId - s_first;
    if (queueId != s_queue || idx < 0 || idx >= s_count || (status != N_DELIVERED && status != N_FAILED) ||
        InterlockedExchange(&s_notifySeen[idx], 1) != 0) {
        InterlockedIncrement(&s_unexpected);
        return;
    }
    if (status == N_DELIVERED)
        InterlockedIncrement(&s_delivered);
    else
        InterlockedIncrement(&s_failed);

    LONG64 now = now_us();
    LONG64 seen = 0;
    do {
        seen = InterlockedExchangeAdd64(&s_lastNotifyUs, 0);
        if (seen >= now)
            break;
    } while (InterlockedCompareExchange64(&s_lastNotifyUs, now, seen) != seen);

    LONG sent = InterlockedExchangeAdd(&s_sentTick[idx], 0);
    if (sent == 0)
        return;
    LONG latency = (LONG)(GetTickCount() - (DWORD)(sent - 1));
    LONG current = 0;
    do {
        current = InterlockedExchangeAdd(&s_minLatency, 0);
        if ((DWORD)current != NO_LATENCY && latency >= current)
            break;
    } while (InterlockedCompareExchange(&s_minLatency, latency, current) != current);
}

// Ceka dok broj obavestenja ne dostigne want ili ne istekne waitMs.
static void wait_notifies(int want, int waitMs)
{
    DWORD waitStart = GetTickCount();
    while (InterlockedExchangeAdd(&s_delivered, 0) + InterlockedExchangeAdd(&s_failed, 0) < want &&
        GetTickCount() - waitStart < (DWORD)waitMs)
        Sleep(10);
    Sleep(GRACE_MS);                               // obavestenje viska ne sme da promakne
}

// Broj poruka u DLQ-u reda; -1 kad servis odbije zahtev. Prvih resendMax poruka se salje ponovo.
static int read_dead(const SenderArgs& a, SenderReport* out, int resendMax)
{
    MqsDeadLetter* letters = NULL;
    int count = 0;
    int code = GetDeadLetters(a.queueId, &letters, &count);
    if (resendMax < 0)
        out->deadCode = code;
    if (code != R_OK)
        return -1;
    for (int i = 0; i < count; ++i) {
        if (resendMax < 0 && !testapp_check((const char*)letters[i].data, letters[i].messageId, letters[i].size))
            ++out->deadCorrupted;
        int idx = letters[i].messageId - a.firstId;
        if (i < resendMax && idx >= 0 && idx < a.count) {
            InterlockedExchange(&s_notifySeen[idx], 0);   // novo obavestenje za istu poruku je ocekivano
            if (Resend(a.queueId, letters[i].messageId) == R_OK)
                ++out->resendOk;
            else
                InterlockedExchange(&s_notifySeen[idx], 1);
        }
    }
    MqsFreeDeadLetters(letters, count);
    return count;
}

static void tally(SenderReport* r, int code)
{
    if (code >= 0 && code < RESULT_CODES)
        ++r->codes[code];
    else if (code == MQS_ERR_CONNECTION)
        ++r->connErrors;
    else if (code == MQS_ERR_TIMEOUT)
        ++r->timeouts;
    else if (code == MQS_ERR_ARGUMENT)
        ++r->argErrors;
    else
        ++r->otherCodes;
}

bool testapp_send(const SenderArgs& a, SenderReport* out)
{
    *out = {};
    out->minNotifyMs = NO_LATENCY;
    if (a.count < 1 || a.size < 0)
        return false;
    if (!MqsConnect(SERVICE_HOST, a.port))
        return false;
    out->connected = true;

    char* buf = (char*)malloc((size_t)a.size + 1);
    s_notifySeen = (volatile LONG*)calloc((size_t)a.count, sizeof(LONG));
    s_sentTick = (volatile LONG*)calloc((size_t)a.count, sizeof(LONG));
    if (buf == NULL || s_notifySeen == NULL || s_sentTick == NULL) {
        free(buf);
        free((void*)s_notifySeen);
        free((void*)s_sentTick);
        s_notifySeen = s_sentTick = NULL;
        MqsDisconnect();
        return false;
    }
    s_first = a.firstId;
    s_count = a.count;
    s_queue = a.queueId;
    InterlockedExchange(&s_delivered, 0);
    InterlockedExchange(&s_failed, 0);
    InterlockedExchange(&s_unexpected, 0);
    InterlockedExchange(&s_minLatency, (LONG)NO_LATENCY);
    InterlockedExchange64(&s_lastNotifyUs, 0);
    MqsSetNotifyCallback(on_notify);

    DWORD t0 = GetTickCount();
    out->firstSendUs = now_us();
    for (int i = 0; i < a.count; ++i) {
        int id = a.firstId + i;
        testapp_fill(buf, id, a.size);
        int code = SendMessage(a.queueId, id, buf, a.size, a.needAck);
        if (code == R_NO_BUFFER && a.retryMs > 0) {
            DWORD retryStart = GetTickCount();
            while (code == R_NO_BUFFER && GetTickCount() - retryStart < (DWORD)a.waitMs) {
                Sleep((DWORD)a.retryMs);
                ++out->retries;
                code = SendMessage(a.queueId, id, buf, a.size, a.needAck);
            }
        }
        InterlockedExchange(&s_sentTick[i], (LONG)(GetTickCount() + 1));
        ++out->sent;
        tally(out, code);
        if (a.needAck && code == R_OK)
            ++out->expectedNotify;
    }

    for (int i = 0; i < a.repeatCount && i < a.count; ++i) {
        int id = a.firstId + i;
        testapp_fill(buf, id, a.size);
        ++out->sent;
        tally(out, SendMessage(a.queueId, id, buf, a.size, a.needAck));
    }
    out->lastSendUs = now_us();

    if (a.needAck)
        wait_notifies(out->expectedNotify, a.waitMs);

    if (a.deadCheck) {
        if (a.deadPauseMs > 0)
            Sleep((DWORD)a.deadPauseMs);
        out->deadCount = read_dead(a, out, -1);
        if (a.deadResend > 0 && out->deadCount > 0) {
            read_dead(a, out, a.deadResend);
            wait_notifies(out->expectedNotify + out->resendOk, a.waitMs);
        }
        out->deadAfter = read_dead(a, out, 0);
    }
    out->elapsedMs = GetTickCount() - t0;

    MqsSetNotifyCallback(NULL);
    MqsDisconnect();
    out->delivered = (int)InterlockedExchangeAdd(&s_delivered, 0);
    out->failed = (int)InterlockedExchangeAdd(&s_failed, 0);
    out->unexpectedNotify = (int)InterlockedExchangeAdd(&s_unexpected, 0);
    out->minNotifyMs = (DWORD)InterlockedExchangeAdd(&s_minLatency, 0);
    out->lastNotifyUs = (long long)InterlockedExchangeAdd64(&s_lastNotifyUs, 0);
    free(buf);
    free((void*)s_notifySeen);
    free((void*)s_sentTick);
    s_notifySeen = s_sentTick = NULL;
    return true;
}

int testapp_format_sender(const SenderReport& r, char* buf, int cap)
{
    long latency = r.minNotifyMs == NO_LATENCY ? -1 : (long)r.minNotifyMs;
    return snprintf(buf, (size_t)cap,
        "SENDER poslato=%d ok=%d unknown_queue=%d too_big=%d duplicate=%d no_buffer=%d not_found=%d "
        "already_subscribed=%d link_down=%d greska_veze=%d isteklo=%d neispravno=%d ostalo=%d "
        "delivered=%d failed=%d neocekivano=%d notify_min_ms=%ld ms=%lu",
        r.sent, r.codes[R_OK], r.codes[R_UNKNOWN_QUEUE], r.codes[R_TOO_BIG], r.codes[R_DUPLICATE],
        r.codes[R_NO_BUFFER], r.codes[R_NOT_FOUND], r.codes[R_ALREADY_SUBSCRIBED], r.codes[R_LINK_DOWN],
        r.connErrors, r.timeouts, r.argErrors, r.otherCodes,
        r.delivered, r.failed, r.unexpectedNotify, latency, (unsigned long)r.elapsedMs);
}

int testapp_format_sender_timing(const SenderReport& r, char* buf, int cap)
{
    return snprintf(buf, (size_t)cap,
        "MERENJE prvo_slanje_us=%lld poslednje_slanje_us=%lld poslednje_obavestenje_us=%lld ponovljeno=%d",
        r.firstSendUs, r.lastSendUs, r.lastNotifyUs, r.retries);
}

int testapp_format_sender_dead(const SenderReport& r, char* buf, int cap)
{
    return snprintf(buf, (size_t)cap, "DLQ kod=%s broj=%d ostecenih=%d ponovo_ok=%d posle=%d",
        testapp_code_name(r.deadCode), r.deadCount, r.deadCorrupted, r.resendOk, r.deadAfter);
}

//  receiver

static CRITICAL_SECTION s_rcvCs;
static bool             s_rcvCsReady = false;
static unsigned char* s_seen = NULL;
static bool             s_block = false;
static int              s_delay = 0;
static int              s_received = 0;
static int              s_distinct = 0;
static int              s_duplicates = 0;
static int              s_disordered = 0;
static int              s_corrupted = 0;
static int              s_outOfRange = 0;
static int              s_last = -1;
static DWORD            s_lastTick = 0;
static long long        s_firstUs = 0;
static long long        s_lastUs = 0;

static void on_message(int queueId, int messageId, const void* data, int size)
{
    (void)queueId;
    EnterCriticalSection(&s_rcvCs);
    ++s_received;
    if (messageId < 0 || messageId >= MAX_TRACKED_ID) {
        ++s_outOfRange;
    }
    else if (s_seen[messageId] != 0) {
        ++s_duplicates;
    }
    else {
        s_seen[messageId] = 1;
        ++s_distinct;
    }
    if (messageId < s_last)
        ++s_disordered;
    s_last = messageId;
    if (!testapp_check((const char*)data, messageId, size))
        ++s_corrupted;
    s_lastTick = GetTickCount();
    s_lastUs = now_us();
    if (s_received == 1)
        s_firstUs = s_lastUs;
    LeaveCriticalSection(&s_rcvCs);

    if (s_block) {
        printf("RECEIVER blokiran poruka=%d\n", messageId);
        fflush(stdout);
        for (;;)
            Sleep(1000);
    }
    if (s_delay > 0)
        Sleep((DWORD)s_delay);
}

bool testapp_receive(const ReceiverArgs& a, ReceiverReport* out)
{
    *out = {};
    if (!s_rcvCsReady) {
        InitializeCriticalSection(&s_rcvCs);
        s_rcvCsReady = true;
    }
    s_seen = (unsigned char*)calloc((size_t)MAX_TRACKED_ID, 1);
    if (s_seen == NULL)
        return false;
    s_block = a.block;
    s_delay = a.delayMs;
    s_received = s_distinct = s_duplicates = s_disordered = s_corrupted = s_outOfRange = 0;
    s_last = -1;
    s_lastTick = GetTickCount();
    s_firstUs = s_lastUs = 0;

    if (!MqsConnect(SERVICE_HOST, a.port)) {
        free(s_seen);
        s_seen = NULL;
        return false;
    }
    out->connected = true;

    DWORD t0 = GetTickCount();
    out->subscribeCode = MqsSubscribe(a.queueId, on_message);
    if (out->subscribeCode == R_OK) {
        if (a.announce) {
            puts("RECEIVER spreman");
            fflush(stdout);
        }
        DWORD reachedAt = 0;
        for (;;) {
            Sleep(10);
            EnterCriticalSection(&s_rcvCs);
            int received = s_received;
            DWORD last = s_lastTick;
            LeaveCriticalSection(&s_rcvCs);
            DWORD now = GetTickCount();                // posle citanja, da last nikad ne bude noviji od now

            if (now - t0 >= (DWORD)a.totalMs)
                break;
            if (a.expected > 0 && received >= a.expected) {
                if (reachedAt == 0)
                    reachedAt = now;
                else if (now - reachedAt >= GRACE_MS)
                    break;
            }
            else if (!a.block && received > 0 && (int)(now - last) >= a.idleMs) {
                break;
            }
        }
    }
    out->elapsedMs = GetTickCount() - t0;
    MqsDisconnect();

    EnterCriticalSection(&s_rcvCs);
    out->received = s_received;
    out->distinct = s_distinct;
    out->duplicates = s_duplicates;
    out->disordered = s_disordered;
    out->corrupted = s_corrupted;
    out->outOfRange = s_outOfRange;
    out->firstUs = s_firstUs;
    out->lastUs = s_lastUs;
    LeaveCriticalSection(&s_rcvCs);
    free(s_seen);
    s_seen = NULL;
    return true;
}

int testapp_format_receiver(const ReceiverReport& r, char* buf, int cap)
{
    return snprintf(buf, (size_t)cap,
        "RECEIVER pretplata=%s primljeno=%d razlicitih=%d duplikata=%d neuredno=%d ostecenih=%d van_opsega=%d ms=%lu",
        testapp_code_name(r.subscribeCode), r.received, r.distinct, r.duplicates, r.disordered, r.corrupted,
        r.outOfRange, (unsigned long)r.elapsedMs);
}

int testapp_format_receiver_timing(const ReceiverReport& r, char* buf, int cap)
{
    return snprintf(buf, (size_t)cap, "MERENJE prvo_us=%lld poslednje_us=%lld", r.firstUs, r.lastUs);
}

//  dead i resend

bool testapp_dead(int port, int queueId, DeadItemFn onItem, void* ctx, DeadReport* out)
{
    *out = {};
    if (!MqsConnect(SERVICE_HOST, port))
        return false;
    out->connected = true;

    MqsDeadLetter* letters = NULL;
    int count = 0;
    out->code = GetDeadLetters(queueId, &letters, &count);
    if (out->code == R_OK) {
        out->count = count;
        for (int i = 0; i < count; ++i) {
            if (!testapp_check((const char*)letters[i].data, letters[i].messageId, letters[i].size))
                ++out->corrupted;
            if (onItem != NULL)
                onItem(letters[i].messageId, letters[i].size, ctx);
        }
        MqsFreeDeadLetters(letters, count);
    }
    MqsDisconnect();
    return true;
}

int testapp_format_dead(int queueId, const DeadReport& r, char* buf, int cap)
{
    return snprintf(buf, (size_t)cap, "DEAD red=%d kod=%s broj=%d ostecenih=%d",
        queueId, testapp_code_name(r.code), r.count, r.corrupted);
}

bool testapp_resend(int port, int queueId, int messageId, int* code)
{
    if (!MqsConnect(SERVICE_HOST, port))
        return false;
    *code = Resend(queueId, messageId);
    MqsDisconnect();
    return true;
}

//  komandna linija

static bool parse_int(const char* s, long long lo, long long hi, int* out)
{
    if (s == NULL || s[0] < '0' || s[0] > '9')
        return false;
    char* end = NULL;
    long long v = strtoll(s, &end, 10);
    if (*end != '\0' || v < lo || v > hi || (end - s) > 12)
        return false;
    *out = (int)v;
    return true;
}

// "ime=vrednost": vraca vrednost ako argument pocinje sa tim imenom, inace NULL.
static const char* option_value(const char* arg, const char* name)
{
    size_t n = strlen(name);
    if (strncmp(arg, name, n) == 0 && arg[n] == '=')
        return arg + n + 1;
    return NULL;
}

static int usage()
{
    fprintf(stderr,
        "Upotreba:\n"
        "  TestApp sender <port> <queueId> <broj> <velicina> <needAck 0|1> [prviMessageId] [cekanje=<ms>] [ponovo=<broj>] [pritisak=<ms>]\n"
        "         [dlq=<brojPonovnih>] [pauza=<ms>]\n"
        "  TestApp receiver <port> <queueId> [blok] [ocekivano=<broj>] [mirovanje=<s>] [ukupno=<s>] [kasni=<ms>]\n"
        "  TestApp dead <port> <queueId>\n"
        "  TestApp resend <port> <queueId> <messageId>\n");
    return 1;
}

static void print_dead_item(int messageId, int size, void*)
{
    printf("  poruka=%d velicina=%d\n", messageId, size);
}

static void print_line(const char* line)
{
    puts(line);
    fflush(stdout);
}

static int run_sender(int argc, char** argv)
{
    SenderArgs a = {};
    a.firstId = 1;
    a.waitMs = DEFAULT_WAIT_MS;
    int ack = 0;
    if (argc < 7 || !parse_int(argv[2], 1, 65535, &a.port) || !parse_int(argv[3], 0, 2147483647, &a.queueId) ||
        !parse_int(argv[4], 1, MAX_SEND_COUNT, &a.count) || !parse_int(argv[5], 0, MAX_SEND_SIZE, &a.size) ||
        !parse_int(argv[6], 0, 1, &ack))
        return usage();
    a.needAck = ack == 1;

    bool firstGiven = false;
    for (int i = 7; i < argc; ++i) {
        const char* wait = option_value(argv[i], "cekanje");
        const char* repeat = option_value(argv[i], "ponovo");
        const char* retry = option_value(argv[i], "pritisak");
        const char* dead = option_value(argv[i], "dlq");
        const char* pause = option_value(argv[i], "pauza");
        if (wait != NULL) {
            if (!parse_int(wait, 0, 3600000, &a.waitMs))
                return usage();
        }
        else if (repeat != NULL) {
            if (!parse_int(repeat, 0, a.count, &a.repeatCount))
                return usage();
        }
        else if (retry != NULL) {
            if (!parse_int(retry, 0, 60000, &a.retryMs))
                return usage();
        }
        else if (dead != NULL) {
            if (!parse_int(dead, 0, a.count, &a.deadResend))
                return usage();
            a.deadCheck = true;
        }
        else if (pause != NULL) {
            if (!parse_int(pause, 0, 3600000, &a.deadPauseMs))
                return usage();
        }
        else if (!firstGiven && parse_int(argv[i], 0, 2147483647, &a.firstId)) {
            firstGiven = true;
        }
        else {
            return usage();
        }
    }
    if ((long long)a.firstId + a.count - 1 > 2147483647LL)
        return usage();

    SenderReport r = {};
    if (!testapp_send(a, &r)) {
        fprintf(stderr, "Greska: nema veze sa servisom na portu %d\n", a.port);
        return 2;
    }
    char line[512] = {};
    testapp_format_sender(r, line, sizeof(line));
    print_line(line);
    testapp_format_sender_timing(r, line, sizeof(line));
    print_line(line);
    if (a.deadCheck) {
        testapp_format_sender_dead(r, line, sizeof(line));
        print_line(line);
    }
    return 0;
}

static int run_receiver(int argc, char** argv)
{
    ReceiverArgs a = {};
    a.idleMs = DEFAULT_IDLE_MS;
    a.totalMs = DEFAULT_TOTAL_MS;
    a.announce = true;
    if (argc < 4 || !parse_int(argv[2], 1, 65535, &a.port) || !parse_int(argv[3], 0, 2147483647, &a.queueId))
        return usage();

    for (int i = 4; i < argc; ++i) {
        const char* v = NULL;
        int n = 0;
        if (strcmp(argv[i], "blok") == 0) {
            a.block = true;
        }
        else if ((v = option_value(argv[i], "ocekivano")) != NULL && parse_int(v, 0, 100000000, &a.expected)) {
        }
        else if ((v = option_value(argv[i], "mirovanje")) != NULL && parse_int(v, 1, 3600, &n)) {
            a.idleMs = n * 1000;
        }
        else if ((v = option_value(argv[i], "ukupno")) != NULL && parse_int(v, 1, 86400, &n)) {
            a.totalMs = n * 1000;
        }
        else if ((v = option_value(argv[i], "kasni")) != NULL && parse_int(v, 0, 3600000, &a.delayMs)) {
        }
        else {
            return usage();
        }
    }

    ReceiverReport r = {};
    if (!testapp_receive(a, &r)) {
        fprintf(stderr, "Greska: nema veze sa servisom na portu %d\n", a.port);
        return 2;
    }
    char line[512] = {};
    testapp_format_receiver(r, line, sizeof(line));
    print_line(line);
    testapp_format_receiver_timing(r, line, sizeof(line));
    print_line(line);
    return r.subscribeCode == R_OK ? 0 : 3;
}

static int run_dead(int argc, char** argv)
{
    int port = 0, queueId = 0;
    if (argc != 4 || !parse_int(argv[2], 1, 65535, &port) || !parse_int(argv[3], 0, 2147483647, &queueId))
        return usage();

    DeadReport r = {};
    if (!testapp_dead(port, queueId, print_dead_item, NULL, &r)) {
        fprintf(stderr, "Greska: nema veze sa servisom na portu %d\n", port);
        return 2;
    }
    char line[256] = {};
    testapp_format_dead(queueId, r, line, sizeof(line));
    print_line(line);
    return r.code == R_OK ? 0 : 3;
}

static int run_resend(int argc, char** argv)
{
    int port = 0, queueId = 0, messageId = 0;
    if (argc != 5 || !parse_int(argv[2], 1, 65535, &port) || !parse_int(argv[3], 0, 2147483647, &queueId) ||
        !parse_int(argv[4], 0, 2147483647, &messageId))
        return usage();

    int code = 0;
    if (!testapp_resend(port, queueId, messageId, &code)) {
        fprintf(stderr, "Greska: nema veze sa servisom na portu %d\n", port);
        return 2;
    }
    char line[256] = {};
    snprintf(line, sizeof(line), "RESEND red=%d poruka=%d kod=%s", queueId, messageId, testapp_code_name(code));
    print_line(line);
    return code == R_OK ? 0 : 3;
}

int testapp_run(int argc, char** argv)
{
    if (argc < 2)
        return usage();
    if (strcmp(argv[1], "sender") == 0)
        return run_sender(argc, argv);
    if (strcmp(argv[1], "receiver") == 0)
        return run_receiver(argc, argv);
    if (strcmp(argv[1], "dead") == 0)
        return run_dead(argc, argv);
    if (strcmp(argv[1], "resend") == 0)
        return run_resend(argc, argv);
    return usage();
}