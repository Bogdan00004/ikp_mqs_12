// test_stress2.cpp - testovi provere ishoda i CSV reda za stress test 2.
#include <stdio.h>
#include <string.h>
#include "common.h"
#include "protocol.h"
#include "test_util.h"
#include "../StressTest/stress2_stats.h"
#include "../TestApp/testapp.h"

constexpr long long MB = 1024 * 1024;

static const Stress2Config CONFIG = { "lokalni", 100, 1024, 1000, 5, 30 * MB };

static Stress2Result good_result()
{
    Stress2Result r = {};
    r.sender.sent = r.sender.ok = 100;
    r.sender.failed = 105;
    r.sender.firstSendUs = 1000;
    r.sender.lastSendUs = 251000;
    r.dead = { true, 100, 0, 5, 100, 4010, 9000 };
    r.services[0] = { true, 18 * MB, 20 * MB, 10, 10, 90, 92, 1500 };
    return r;
}

static void test_parse_dead()
{
    SenderReport s = {};
    s.minNotifyMs = 4012;
    s.elapsedMs = 9100;
    s.deadCount = 100;
    s.deadCorrupted = 2;
    s.resendOk = 5;
    s.deadAfter = 99;
    char sender[512] = {};
    char dead[256] = {};
    char text[1024] = {};
    testapp_format_sender(s, sender, sizeof(sender));
    testapp_format_sender_dead(s, dead, sizeof(dead));
    snprintf(text, sizeof(text), "%s\n%s\n", sender, dead);

    DeadOutput d = {};
    CHECK(stress2_parse_dead(text, &d));
    CHECK(d.ok && d.count == 100 && d.corrupted == 2 && d.resendOk == 5 && d.countAfter == 99);
    CHECK(d.minNotifyMs == 4012 && d.elapsedMs == 9100);

    CHECK(!stress2_parse_dead(sender, &d));            // nema linije DLQ
    CHECK(!stress2_parse_dead(dead, &d));              // nema glavne linije
    s.deadCode = R_NO_BUFFER;
    testapp_format_sender_dead(s, dead, sizeof(dead));
    snprintf(text, sizeof(text), "%s\n%s\n", sender, dead);
    CHECK(stress2_parse_dead(text, &d) && !d.ok);
}

static void test_evaluate()
{
    Stress2Result r = good_result();
    stress2_evaluate(CONFIG, &r);
    CHECK(r.valid && r.reason[0] == '\0');

    // Ispravna osnova, pa se po jedna stvar pokvari.
    struct Case {
        const char* expected;
        void (*spoil)(Stress2Result*);
    };
    static const Case cases[] = {
        { "nije prihvatio", [](Stress2Result* r) { r->sender.ok = 99; } },
        { "DELIVERED", [](Stress2Result* r) { r->sender.delivered = 1; } },
        { "broj obavestenja FAILED", [](Stress2Result* r) { r->sender.failed = 104; } },
        { "neocekivano", [](Stress2Result* r) { r->sender.unexpected = 1; } },
        { "pre 4*T", [](Stress2Result* r) { r->dead.minNotifyMs = 3000; } },
        { "pre 4*T", [](Stress2Result* r) { r->dead.minNotifyMs = -1; } },
        { "GetDeadLetters", [](Stress2Result* r) { r->dead.ok = false; } },
        { "GetDeadLetters", [](Stress2Result* r) { r->dead.count = 99; } },
        { "ostecen", [](Stress2Result* r) { r->dead.corrupted = 1; } },
        { "Resend", [](Stress2Result* r) { r->dead.resendOk = 4; } },
        { "opet u DLQ", [](Stress2Result* r) { r->dead.countAfter = 95; } },
        { "servis 1: Private Bytes", [](Stress2Result* r) { r->services[0].privateMax = 31 * MB; } },
        { "servis 1: broj niti", [](Stress2Result* r) { r->services[0].threadsMax = 11; } },
        { "servis 2: broj handle-ova", [](Stress2Result* r) {
            r->services[1] = r->services[0];
            r->services[1].handlesMax = 200; } },
    };
    for (const Case& c : cases) {
        r = good_result();
        c.spoil(&r);
        stress2_evaluate(CONFIG, &r);
        CHECK(!r.valid && strstr(r.reason, c.expected) != NULL);
    }
}

static int commas(const char* s)
{
    int n = 0;
    for (; *s != '\0'; ++s)
        n += *s == ',';
    return n;
}

static void test_csv()
{
    char header[1024] = {};
    char row[1024] = {};
    Stress2Result r = good_result();
    stress2_evaluate(CONFIG, &r);
    stress2_csv_header(header, sizeof(header));
    stress2_csv_row(CONFIG, r, row, sizeof(row));
    CHECK(strcmp(row, "lokalni,100,1024,1000,PASS,100,105,100,5,100,250.0,4010,9000,"
        "18.0,20.0,10,10,90,92,1.50,,,,,,,") == 0);
    CHECK(commas(header) == commas(row));
    r.services[1] = r.services[0];
    stress2_csv_row(CONFIG, r, row, sizeof(row));
    CHECK(commas(header) == commas(row));
}

void test_stress2()
{
    test_parse_dead();
    test_evaluate();
    test_csv();
}
