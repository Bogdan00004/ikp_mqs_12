// test_config.cpp - testovi za argumente servisa
#include <stdio.h>
#include <string.h>
#include "common.h"
#include "config.h"
#include "test_util.h"

// Pokrece config_parse nad spiskom argumenata (bez imena programa).
static bool parse(const char* a1, const char* a2, const char* a3, const char* a4, const char* a5,
    const char* const* queues, int queueCount, ServiceConfig* out, const char** error)
{
    char* argv[64] = {};
    int argc = 0;
    argv[argc++] = (char*)"mqs";
    if (a1 != NULL) argv[argc++] = (char*)a1;
    if (a2 != NULL) argv[argc++] = (char*)a2;
    if (a3 != NULL) argv[argc++] = (char*)a3;
    if (a4 != NULL) argv[argc++] = (char*)a4;
    if (a5 != NULL) argv[argc++] = (char*)a5;
    for (int i = 0; i < queueCount; ++i)
        argv[argc++] = (char*)queues[i];
    return config_parse(argc, argv, out, error);
}

static void check_rejected(const char* a1, const char* a2, const char* a3, const char* a4, const char* a5,
    const char* q)
{
    ServiceConfig cfg = {};
    cfg.serviceId = 77;
    const char* error = NULL;
    const char* queues[1] = { q };
    bool ok = parse(a1, a2, a3, a4, a5, queues, q != NULL ? 1 : 0, &cfg, &error);
    CHECK(!ok);
    CHECK(error != NULL);
    CHECK(cfg.serviceId == 77 && cfg.queueIds == NULL);          // out se ne dira kad parsiranje ne uspe
}

static void test_valid()
{
    ServiceConfig cfg = {};
    const char* error = NULL;
    const char* q1[3] = { "1", "2", "3" };
    CHECK(parse("1", "5000", "6000", "7000", "-", q1, 3, &cfg, &error));
    CHECK(cfg.serviceId == 1);
    CHECK(cfg.T_ms == 5000);
    CHECK(cfg.localPort == 6000);
    CHECK(cfg.peerPort == 7000);
    CHECK(cfg.peerHost[0] == '\0');
    CHECK(cfg.queueCount == 3);
    CHECK(cfg.queueIds != NULL && cfg.queueIds[0] == 1 && cfg.queueIds[1] == 2 && cfg.queueIds[2] == 3);
    config_free(&cfg);
    CHECK(cfg.queueIds == NULL && cfg.queueCount == 0);
    config_free(&cfg);                                           // drugi put je bezopasan
    config_free(NULL);

    const char* q2[2] = { "10", "11" };
    CHECK(parse("2", "5000", "6001", "7000", "127.0.0.1", q2, 2, &cfg, &error));
    CHECK(cfg.serviceId == 2);
    CHECK(strcmp(cfg.peerHost, "127.0.0.1") == 0);
    CHECK(cfg.queueCount == 2 && cfg.queueIds[0] == 10 && cfg.queueIds[1] == 11);
    config_free(&cfg);

    // Servis 1 moze da dobije adresu; ne koristi je.
    const char* q3[1] = { "0" };
    CHECK(parse("1", "20", "6000", "7000", "10.0.0.5", q3, 1, &cfg, &error));
    CHECK(strcmp(cfg.peerHost, "10.0.0.5") == 0);
    CHECK(cfg.queueIds[0] == 0 && cfg.T_ms == 20);
    config_free(&cfg);

    // Granice
    CHECK(parse("2", "3600000", "1", "65535", "host", q3, 1, &cfg, &error));
    CHECK(cfg.T_ms == 3600000 && cfg.localPort == 1 && cfg.peerPort == 65535);
    config_free(&cfg);

    const char* q4[1] = { "2147483647" };
    CHECK(parse("1", "1", "6000", "7000", "-", q4, 1, &cfg, &error));
    CHECK(cfg.queueIds[0] == 2147483647 && cfg.T_ms == 1);
    config_free(&cfg);

    // Najduza dozvoljena adresa ima 63 znaka.
    char host[80] = {};
    memset(host, 'a', 63);
    host[63] = '\0';
    CHECK(parse("2", "5000", "6001", "7000", host, q3, 1, &cfg, &error));
    CHECK(strcmp(cfg.peerHost, host) == 0);
    config_free(&cfg);

    // Poziv bez mesta za tekst greske takodje radi.
    CHECK(parse("1", "5000", "6000", "7000", "-", q3, 1, &cfg, NULL));
    config_free(&cfg);
}

static void test_invalid()
{
    check_rejected("1", "5000", "6000", "7000", "-", NULL);      // nema nijednog reda
    check_rejected("0", "5000", "6000", "7000", "-", "1");
    check_rejected("3", "5000", "6000", "7000", "-", "1");
    check_rejected("x", "5000", "6000", "7000", "-", "1");
    check_rejected("-1", "5000", "6000", "7000", "-", "1");
    check_rejected("", "5000", "6000", "7000", "-", "1");
    check_rejected("1", "0", "6000", "7000", "-", "1");
    check_rejected("1", "3600001", "6000", "7000", "-", "1");
    check_rejected("1", "abc", "6000", "7000", "-", "1");
    check_rejected("1", "50x", "6000", "7000", "-", "1");        // smece iza broja
    check_rejected("1", " 50", "6000", "7000", "-", "1");        // razmak ispred broja
    check_rejected("1", "99999999999999999999", "6000", "7000", "-", "1");
    check_rejected("1", "5000", "0", "7000", "-", "1");
    check_rejected("1", "5000", "65536", "7000", "-", "1");
    check_rejected("1", "5000", "6000", "0", "-", "1");
    check_rejected("1", "5000", "6000", "65536", "-", "1");
    check_rejected("1", "5000", "6000", "6000", "-", "1");       // isti port za procese i za vezu
    check_rejected("2", "5000", "6001", "7000", "-", "1");       // servis 2 bez adrese
    check_rejected("2", "5000", "6001", "7000", "", "1");
    check_rejected("1", "5000", "6000", "7000", "-", "-1");
    check_rejected("1", "5000", "6000", "7000", "-", "x");
    check_rejected("1", "5000", "6000", "7000", "-", "2147483648");

    char longHost[80] = {};
    memset(longHost, 'a', 64);                                   // 64 znaka ne staju u peerHost
    longHost[64] = '\0';
    check_rejected("2", "5000", "6001", "7000", longHost, "1");

    // Premalo argumenata
    ServiceConfig cfg = {};
    const char* error = NULL;
    char* few[] = { (char*)"mqs", (char*)"1", (char*)"5000" };
    CHECK(!config_parse(3, few, &cfg, &error) && error != NULL);
    CHECK(!config_parse(1, few, &cfg, &error) && error != NULL);
    CHECK(!config_parse(0, few, &cfg, NULL));
}

static void test_queues()
{
    ServiceConfig cfg = {};
    const char* error = NULL;

    const char* dup[3] = { "1", "2", "1" };
    CHECK(!parse("1", "5000", "6000", "7000", "-", dup, 3, &cfg, &error));
    CHECK(error != NULL && cfg.queueIds == NULL);

    const char* dupNeighbours[2] = { "5", "5" };
    CHECK(!parse("1", "5000", "6000", "7000", "-", dupNeighbours, 2, &cfg, &error));

    // 1.024 reda staje u HELLO, 1.025 ne.
    char text[1100][8] = {};
    const char* ids[1100]= {};
    for (int i = 0; i < 1100; ++i) {
        sprintf(text[i], "%d", i);
        ids[i] = text[i];
    }
    char* argv[1120] = {};
    int argc = 0;
    argv[argc++] = (char*)"mqs";
    argv[argc++] = (char*)"1";
    argv[argc++] = (char*)"5000";
    argv[argc++] = (char*)"6000";
    argv[argc++] = (char*)"7000";
    argv[argc++] = (char*)"-";
    for (int i = 0; i < 1024; ++i)
        argv[argc++] = (char*)ids[i];
    CHECK(config_parse(argc, argv, &cfg, &error));
    CHECK(cfg.queueCount == 1024 && cfg.queueIds[1023] == 1023);
    config_free(&cfg);

    argv[argc++] = (char*)ids[1024];
    CHECK(!config_parse(argc, argv, &cfg, &error));
    CHECK(error != NULL && cfg.queueIds == NULL);
}

static void test_usage()
{
    const char* usage = config_usage();
    CHECK(usage != NULL && strlen(usage) > 40);
    CHECK(strstr(usage, "mqs 1 5000 6000 7000 - 1 2 3") != NULL);
    CHECK(strstr(usage, "mqs 2 5000 6001 7000 127.0.0.1 10 11") != NULL);
    CHECK(strstr(usage, "MQS_POOL_BLOCKS") != NULL);
}

// Vrednost promenljive okruzenja MQS_POOL_BLOCKS: out se menja samo kad je tekst ispravan.
static void check_pool_blocks(const char* text, bool valid, int expected)
{
    int out = 12345;
    CHECK(config_pool_blocks(text, &out) == valid);
    CHECK(out == (valid ? expected : 12345));
}

static void test_pool_blocks()
{
    check_pool_blocks(NULL, true, POOL_BLOCKS);
    check_pool_blocks("", true, POOL_BLOCKS);
    check_pool_blocks("1", true, 1);
    check_pool_blocks("4", true, 4);
    check_pool_blocks("16384", true, 16384);
    check_pool_blocks("262144", true, MAX_POOL_BLOCKS);
    check_pool_blocks("0", false, 0);
    check_pool_blocks("-5", false, 0);
    check_pool_blocks("+4", false, 0);
    check_pool_blocks(" 4", false, 0);
    check_pool_blocks("4 ", false, 0);
    check_pool_blocks("12x", false, 0);
    check_pool_blocks("abc", false, 0);
    check_pool_blocks("262145", false, 0);
    check_pool_blocks("99999999999", false, 0);
}

void test_config()
{
    test_valid();
    test_invalid();
    test_queues();
    test_usage();
    test_pool_blocks();
}