// config.cpp - citanje i provera argumenata servisa
#include "config.h"
#include <errno.h>
#include <limits.h>
#include <stdlib.h>
#include <string.h>
#include "protocol.h"

constexpr int MIN_ARGS = 7;                     // program + 5 argumenata + bar jedan red
constexpr int MAX_T_MS = 3600000;
constexpr int MAX_PORT = 65535;

static bool parse_int(const char* text, int lo, int hi, int* out)
{
    if (text == NULL || text[0] < '0' || text[0] > '9')
        return false;
    char* end = NULL;
    errno = 0;
    long value = strtol(text, &end, 10);
    if (errno != 0 || end == text || *end != '\0' || value < lo || value > hi)
        return false;
    *out = (int)value;
    return true;
}

const char* config_usage()
{
    return "Upotreba: mqs <idServisa 1|2> <T u ms> <port za procese> <port veze> <adresa drugog servisa ili -> <idRedova...>\n"
        "Primer:   mqs 1 5000 6000 7000 - 1 2 3\n"
        "          mqs 2 5000 6001 7000 127.0.0.1 10 11\n"
        "Promenljiva okruzenja MQS_POOL_BLOCKS menja broj blokova u poolu (podrazumevano 16384).\n";
}

bool config_pool_blocks(const char* text, int* out)
{
    if (text == NULL || text[0] == '\0') {
        *out = POOL_BLOCKS;
        return true;
    }
    return parse_int(text, 1, MAX_POOL_BLOCKS, out);
}

static bool has_queue(const int* ids, int count, int id)
{
    for (int i = 0; i < count; ++i)
        if (ids[i] == id)
            return true;
    return false;
}

bool config_parse(int argc, char** argv, ServiceConfig* out, const char** error)
{
    const char* ignored = NULL;
    if (error == NULL)
        error = &ignored;

    if (argc < MIN_ARGS) {
        *error = "premalo argumenata";
        return false;
    }

    ServiceConfig cfg = {};
    if (!parse_int(argv[1], 1, 2, &cfg.serviceId)) {
        *error = "idServisa mora biti 1 ili 2";
        return false;
    }
    if (!parse_int(argv[2], 1, MAX_T_MS, &cfg.T_ms)) {
        *error = "T mora biti ceo broj milisekundi od 1 do 3600000";
        return false;
    }
    if (!parse_int(argv[3], 1, MAX_PORT, &cfg.localPort)) {
        *error = "port za procese mora biti od 1 do 65535";
        return false;
    }
    if (!parse_int(argv[4], 1, MAX_PORT, &cfg.peerPort)) {
        *error = "port veze mora biti od 1 do 65535";
        return false;
    }
    if (cfg.localPort == cfg.peerPort) {
        *error = "port za procese i port veze moraju biti razliciti";
        return false;
    }

    bool noPeer = strcmp(argv[5], "-") == 0;
    if (cfg.serviceId == 2 && (noPeer || argv[5][0] == '\0')) {
        *error = "servis 2 mora da dobije adresu servisa 1";
        return false;
    }
    if (strlen(argv[5]) >= sizeof(cfg.peerHost)) {
        *error = "adresa drugog servisa je predugacka";
        return false;
    }
    if (!noPeer)
        strcpy(cfg.peerHost, argv[5]);

    int count = argc - 6;
    if (count > MAX_HELLO_QUEUES) {
        *error = "previse redova (najvise 1024)";
        return false;
    }
    int* ids = (int*)calloc((size_t)count, sizeof(int));
    if (ids == NULL) {
        *error = "nema memorije";
        return false;
    }
    for (int i = 0; i < count; ++i) {
        int id = 0;
        if (!parse_int(argv[6 + i], 0, INT_MAX, &id)) {
            free(ids);
            *error = "ID reda mora biti nenegativan ceo broj";
            return false;
        }
        if (has_queue(ids, i, id)) {
            free(ids);
            *error = "ID reda je naveden dvaput";
            return false;
        }
        ids[i] = id;
    }

    cfg.queueIds = ids;
    cfg.queueCount = count;
    *out = cfg;
    return true;
}

void config_free(ServiceConfig* cfg)
{
    if (cfg == NULL)
        return;
    free(cfg->queueIds);
    cfg->queueIds = NULL;
    cfg->queueCount = 0;
}