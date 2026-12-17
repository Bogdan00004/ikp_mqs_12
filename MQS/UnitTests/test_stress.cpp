// test_stress.cpp - testovi obrade izlaza TestApp procesa i racunanja propusnosti za stress test.
#include <math.h>
#include <stdio.h>
#include <string.h>
#include "common.h"
#include "protocol.h"
#include "test_util.h"
#include "../StressTest/stress_stats.h"
#include "../TestApp/testapp.h"

constexpr int PER_QUEUE = 100;

static bool near_value(double a, double b)
{
    return fabs(a - b) < 0.001;
}

static bool contains(const char* text, const char* part)
{
    return strstr(text, part) != NULL;
}

// Izlaz posiljaoca i primaoca onako kako ga ispisuje TestApp.
static void sender_text(const SenderReport& r, char* out, int cap)
{
    char a[512] = {};
    char b[512] = {};
    testapp_format_sender(r, a, sizeof(a));
    testapp_format_sender_timing(r, b, sizeof(b));
    snprintf(out, (size_t)cap, "%s\n%s\n", a, b);
}

static void receiver_text(const ReceiverReport& r, char* out, int cap)
{
    char a[512] = {};
    char b[512] = {};
    testapp_format_receiver(r, a, sizeof(a));
    testapp_format_receiver_timing(r, b, sizeof(b));
    snprintf(out, (size_t)cap, "RECEIVER spreman\n%s\n%s\n", a, b);
}

static SenderOutput good_sender(long long first, long long lastSend, long long lastNotify, bool needAck)
{
    SenderOutput s = {};
    s.sent = PER_QUEUE;
    s.ok = PER_QUEUE;
    s.delivered = needAck ? PER_QUEUE : 0;
    s.firstSendUs = first;
    s.lastSendUs = lastSend;
    s.lastNotifyUs = needAck ? lastNotify : 0;
    return s;
}

static ReceiverOutput good_receiver(long long first, long long last)
{
    ReceiverOutput r = {};
    r.subscribed = true;
    r.received = PER_QUEUE;
    r.distinct = PER_QUEUE;
    r.firstUs = first;
    r.lastUs = last;
    return r;
}

static void test_find_value()
{
    long long v = 0;
    CHECK(stress_find_value("SENDER poslato=5 notify_min_ms=7 ms=9", "ms", &v) && v == 9);
    CHECK(stress_find_value("SENDER poslato=5 notify_min_ms=7 ms=9", "notify_min_ms", &v) && v == 7);
    CHECK(stress_find_value("SENDER poslato=5 notify_min_ms=7 ms=9", "poslato", &v) && v == 5);
    CHECK(stress_find_value("xok=3 ok=4", "ok", &v) && v == 4);                  // kljuc mora da pocinje na pocetku reci
    CHECK(stress_find_value("a=1\nb=22", "b", &v) && v == 22);                   // pocetak reda
    CHECK(stress_find_value("t=-1", "t", &v) && v == -1);
    CHECK(stress_find_value("big=5000000000", "big", &v) && v == 5000000000LL);
    CHECK(!stress_find_value("okx=3", "ok", &v));
    CHECK(!stress_find_value("ok=", "ok", &v));
    CHECK(!stress_find_value("ok=abc", "ok", &v));
    CHECK(!stress_find_value("", "ok", &v));
    CHECK(!stress_find_value("a=1", "b", &v));
}

static void test_parse()
{
    char text[1024] = {};

    SenderReport s = {};
    s.sent = 10;
    s.codes[R_OK] = 7;
    s.codes[R_NO_BUFFER] = 2;
    s.codes[R_DUPLICATE] = 1;
    s.delivered = 6;
    s.failed = 1;
    s.unexpectedNotify = 3;
    s.retries = 11;
    s.firstSendUs = 5000000000LL;
    s.lastSendUs = 6000000000LL;
    s.lastNotifyUs = 7000000000LL;
    s.minNotifyMs = 0xFFFFFFFF;
    sender_text(s, text, sizeof(text));
    SenderOutput so = {};
    CHECK(stress_parse_sender(text, &so));
    CHECK(so.sent == 10 && so.ok == 7 && so.noBuffer == 2 && so.otherCodes == 1);
    CHECK(so.delivered == 6 && so.failed == 1 && so.unexpected == 3 && so.retries == 11);
    CHECK(so.firstSendUs == 5000000000LL && so.lastSendUs == 6000000000LL && so.lastNotifyUs == 7000000000LL);

    // Bez linije merenja ili bez glavne linije izlaz nije upotrebljiv.
    char a[512] = {};
    testapp_format_sender(s, a, sizeof(a));
    CHECK(!stress_parse_sender(a, &so));
    testapp_format_sender_timing(s, a, sizeof(a));
    CHECK(!stress_parse_sender(a, &so));
    CHECK(!stress_parse_sender("", &so));
    CHECK(!stress_parse_sender("Greska: nema veze sa servisom na portu 6200", &so));

    ReceiverReport r = {};
    r.subscribeCode = R_OK;
    r.received = 99;
    r.distinct = 98;
    r.corrupted = 2;
    r.outOfRange = 3;
    r.firstUs = 8000000000LL;
    r.lastUs = 9000000000LL;
    receiver_text(r, text, sizeof(text));
    ReceiverOutput ro = {};
    CHECK(stress_parse_receiver(text, &ro));
    CHECK(ro.subscribed && ro.received == 99 && ro.distinct == 98 && ro.corrupted == 2 && ro.outOfRange == 3);
    CHECK(ro.firstUs == 8000000000LL && ro.lastUs == 9000000000LL);

    r.subscribeCode = R_ALREADY_SUBSCRIBED;
    receiver_text(r, text, sizeof(text));
    CHECK(stress_parse_receiver(text, &ro) && !ro.subscribed);
    CHECK(!stress_parse_receiver("RECEIVER spreman\n", &ro));
    CHECK(!stress_parse_receiver("", &ro));
}

static void test_evaluate_valid()
{
    SenderOutput s[2] = {};
    ReceiverOutput r[2] = {};
    s[0] = good_sender(1000000, 3000000, 5000000, true);
    s[1] = good_sender(1200000, 3500000, 6000000, true);
    r[0] = good_receiver(1100000, 4000000);
    r[1] = good_receiver(1300000, 5500000);

    RunMetrics m = {};
    stress_evaluate(s, r, 2, PER_QUEUE, true, &m);
    CHECK(m.valid && m.reason[0] == '\0');
    CHECK(m.delivered == 200 && m.rejected == 0 && m.failedNotify == 0 && m.retries == 0);
    CHECK(near_value(m.seconds, 5.0));                 // do poslednjeg obavestenja DELIVERED
    CHECK(near_value(m.sendSeconds, 2.5));
    CHECK(near_value(m.perSecond, 40.0));

    for (int i = 0; i < 2; ++i) {
        s[i].lastNotifyUs = 0;
        s[i].delivered = 0;
    }
    stress_evaluate(s, r, 2, PER_QUEUE, false, &m);
    CHECK(m.valid);
    CHECK(near_value(m.seconds, 4.5));                 // do poslednje isporuke primaocu
    CHECK(near_value(m.perSecond, 200.0 / 4.5));

    s[0].retries = 4;
    s[1].retries = 5;
    stress_evaluate(s, r, 2, PER_QUEUE, false, &m);
    CHECK(m.valid && m.retries == 9);

    // Jedan red je dovoljan.
    stress_evaluate(s + 1, r + 1, 1, PER_QUEUE, false, &m);
    CHECK(m.valid && near_value(m.seconds, 4.3));

    // Racuna se od najranijeg prvog slanja, bez obzira na koji red se odnosi.
    s[0].firstSendUs = 1500000;
    s[1].firstSendUs = 1000000;
    stress_evaluate(s, r, 2, PER_QUEUE, false, &m);
    CHECK(m.valid && near_value(m.seconds, 4.5) && near_value(m.sendSeconds, 2.5));
    s[0].firstSendUs = 900000;
    stress_evaluate(s, r, 2, PER_QUEUE, false, &m);
    CHECK(m.valid && near_value(m.seconds, 4.6));
}

static void test_evaluate_invalid()
{
    SenderOutput s[2] = {};
    ReceiverOutput r[2] = {};
    RunMetrics m = {};

    // Ispravna osnova, pa se po jedna stvar pokvari u drugom redu.
    struct Case {
        const char* expected;
        bool        needAck;
        void (*spoil)(SenderOutput*, ReceiverOutput*);
    };
    static const Case cases[] = {
        { "primalac nije pretplacen", false, [](SenderOutput*, ReceiverOutput* r) { r->subscribed = false; } },
        { "servis nije prihvatio", false, [](SenderOutput* s, ReceiverOutput*) { s->ok = PER_QUEUE - 1; s->noBuffer = 1; } },
        { "nisu isporucene", true, [](SenderOutput* s, ReceiverOutput*) { s->failed = 3; s->delivered = PER_QUEUE - 3; } },
        { "nisu isporucene", true, [](SenderOutput* s, ReceiverOutput*) { s->failed = 1; s->delivered = PER_QUEUE - 1; } },
        { "primalac nije dobio sve", false, [](SenderOutput*, ReceiverOutput* r) { r->distinct = PER_QUEUE - 1; r->received = PER_QUEUE - 1; } },
        { "duplikate", false, [](SenderOutput*, ReceiverOutput* r) { r->received = PER_QUEUE + 1; } },
        { "ostecen", false, [](SenderOutput*, ReceiverOutput* r) { r->corrupted = 1; } },
        { "van opsega", false, [](SenderOutput*, ReceiverOutput* r) { r->outOfRange = 1; } },
        { "neocekivano", false, [](SenderOutput* s, ReceiverOutput*) { s->unexpected = 1; } },
        { "nisu stigla sva obavestenja", true, [](SenderOutput* s, ReceiverOutput*) { s->delivered = PER_QUEUE - 1; } },
        { "iako potvrda nije trazena", false, [](SenderOutput* s, ReceiverOutput*) { s->delivered = 1; } },
        { "iako potvrda nije trazena", false, [](SenderOutput* s, ReceiverOutput*) { s->failed = 1; } },
    };
    for (const Case& c : cases) {
        s[0] = good_sender(1000000, 3000000, 5000000, c.needAck);
        s[1] = good_sender(1200000, 3500000, 6000000, c.needAck);
        r[0] = good_receiver(1100000, 4000000);
        r[1] = good_receiver(1300000, 5500000);
        c.spoil(&s[1], &r[1]);
        stress_evaluate(s, r, 2, PER_QUEUE, c.needAck, &m);
        CHECK(!m.valid);
        CHECK(contains(m.reason, "red 2: "));
        CHECK(contains(m.reason, c.expected));
    }

    // Isporucenim se broje razlicite poruke, ne i duplikati.
    s[0] = good_sender(1000000, 3000000, 0, false);
    s[1] = good_sender(1200000, 3500000, 0, false);
    r[0] = good_receiver(1100000, 4000000);
    r[1] = good_receiver(1300000, 5500000);
    r[1].received = PER_QUEUE + 5;
    stress_evaluate(s, r, 2, PER_QUEUE, false, &m);
    CHECK(!m.valid && m.delivered == 2 * PER_QUEUE);

    // Vazi prvi problem po redosledu redova.
    s[0] = good_sender(1000000, 3000000, 0, false);
    s[1] = good_sender(1200000, 3500000, 0, false);
    r[0] = good_receiver(1100000, 4000000);
    r[1] = good_receiver(1300000, 5500000);
    r[0].corrupted = 1;
    r[1].subscribed = false;
    stress_evaluate(s, r, 2, PER_QUEUE, false, &m);
    CHECK(!m.valid && contains(m.reason, "red 1: ") && contains(m.reason, "ostecen"));

    // Brojaci se skupljaju i kad pokretanje nije vazece.
    s[0].noBuffer = 5;
    s[0].retries = 7;
    stress_evaluate(s, r, 2, PER_QUEUE, false, &m);
    CHECK(m.rejected == 5 && m.retries == 7 && m.delivered == 2 * PER_QUEUE);

    // Vremena koja nisu ispravna.
    r[0].corrupted = 0;
    r[1].subscribed = true;
    s[0].noBuffer = 0;
    s[0].firstSendUs = 0;
    s[1].firstSendUs = 0;
    stress_evaluate(s, r, 2, PER_QUEUE, false, &m);
    CHECK(!m.valid && contains(m.reason, "vremena"));
    s[0] = good_sender(1000000, 3000000, 0, false);
    s[1] = good_sender(1200000, 3500000, 0, false);
    r[0] = good_receiver(100, 900000);                 // poslednja isporuka pre prvog slanja
    r[1] = good_receiver(100, 900000);
    stress_evaluate(s, r, 2, PER_QUEUE, false, &m);
    CHECK(!m.valid && contains(m.reason, "vremena"));
}

static void test_median_and_summary()
{
    double a[] = { 3.0, 1.0, 2.0 };
    CHECK(near_value(stress_median(a, 3), 2.0));
    double b[] = { 4.0, 1.0, 3.0, 2.0 };
    CHECK(near_value(stress_median(b, 4), 2.5));
    double c[] = { 7.5 };
    CHECK(near_value(stress_median(c, 1), 7.5));
    CHECK(near_value(stress_median(a, 0), 0.0));
    CHECK(a[0] == 3.0 && a[1] == 1.0 && a[2] == 2.0);   // ulaz se ne menja

    StressConfig cfg = {};
    cfg.perQueue = 10000;
    cfg.size = 128;
    cfg.needAck = true;
    cfg.queues = 4;

    RunMetrics runs[4] = {};
    for (int i = 0; i < 4; ++i) {
        runs[i].valid = true;
        runs[i].seconds = 2.0 + i;
        runs[i].sendSeconds = 1.0 + i;
        runs[i].perSecond = 40000.0 / runs[i].seconds;
        runs[i].retries = 10 * i;
        runs[i].mqsCpuMs = 1000 * (i + 1);
        runs[i].mqsPrivateBytes = (long long)(10 + i) * 1024 * 1024;
        runs[i].mqsThreads = 7 + i;
        runs[i].mqsHandles = 30 - i;
    }
    runs[1].valid = false;                              // izbacuje se iz medijane
    runs[1].perSecond = 1000000.0;
    StressSummary sum = {};
    stress_summarize(cfg, runs, 3, &sum);               // samo prva tri pokretanja
    CHECK(sum.runs == 3 && sum.validRuns == 2 && sum.messages == 40000);
    CHECK(near_value(sum.medianMs, 3000.0));             // medijana 2000 i 4000
    CHECK(near_value(sum.medianSendMs, 2000.0));
    CHECK(near_value(sum.medianPerSecond, (20000.0 + 10000.0) / 2));
    CHECK(near_value(sum.minPerSecond, 10000.0) && near_value(sum.maxPerSecond, 20000.0));
    CHECK(near_value(sum.medianRetries, 10.0));
    CHECK(near_value(sum.medianMqsCpuSeconds, 2.0));
    CHECK(near_value(sum.maxMqsPrivateMb, 12.0) && sum.maxMqsThreads == 9 && sum.maxMqsHandles == 30);

    stress_summarize(cfg, runs, 4, &sum);               // sa sva cetiri, tri su vazeca
    CHECK(sum.validRuns == 3 && near_value(sum.medianMs, 4000.0));

    runs[0].valid = runs[2].valid = runs[3].valid = false;
    stress_summarize(cfg, runs, 4, &sum);
    CHECK(sum.validRuns == 0 && near_value(sum.medianPerSecond, 0.0) && near_value(sum.maxPerSecond, 0.0));
}

static void test_csv()
{
    StressConfig cfg = {};
    cfg.perQueue = 10000;
    cfg.size = 1024;
    cfg.needAck = true;
    cfg.queues = 16;

    StressSummary s = {};
    s.runs = 3;
    s.validRuns = 3;
    s.messages = 160000;
    s.medianMs = 4975.44;
    s.medianSendMs = 4975.2;
    s.medianPerSecond = 32158.4;
    s.minPerSecond = 31973.2;
    s.maxPerSecond = 32722.7;
    s.medianRetries = 74.0;
    s.medianMqsCpuSeconds = 4.666;
    s.maxMqsPrivateMb = 6.24;
    s.maxMqsThreads = 7;
    s.maxMqsHandles = 41;

    char header[512] = {};
    char row[512] = {};
    stress_csv_header(header, sizeof(header));
    stress_csv_row(cfg, s, row, sizeof(row));
    CHECK(strcmp(row, "10000,1024,1,16,3,3,160000,4975.4,4975.2,32158,31973,32723,74,4.67,6.2,7,41") == 0);
    CHECK(strncmp(header, "poruka_po_redu,velicina_B,potvrda,redova,pokretanja,validnih,poruka_ukupno,", 70) == 0);

    int headerCommas = 0;
    int rowCommas = 0;
    for (const char* p = header; *p != '\0'; ++p)
        headerCommas += *p == ',';
    for (const char* p = row; *p != '\0'; ++p)
        rowCommas += *p == ',';
    CHECK(headerCommas == 16 && rowCommas == headerCommas);    // isti broj kolona

    cfg.needAck = false;
    stress_csv_row(cfg, s, row, sizeof(row));
    CHECK(strncmp(row, "10000,1024,0,16,", 16) == 0);
}

void test_stress()
{
    test_find_value();
    test_parse();
    test_evaluate_valid();
    test_evaluate_invalid();
    test_median_and_summary();
    test_csv();
}