// stress2_stats.cpp - provera ishoda stress testa 2 i CSV red
#include "stress2_stats.h"
#include <stdio.h>
#include <string.h>

// Rucke koje se naprave jednom, pri prvom opterecenju: soket posiljaoca i objekti sistema za cekanje.
// Izmereno ih je 8 do 11 i za 100 i za 16.000 poruka; curenje po poruci bi bilo u hiljadama.
constexpr int    HANDLE_SLACK = 24;
constexpr double MB = 1024.0 * 1024.0;

static bool value_int(const char* text, const char* key, int* out)
{
    long long v = 0;
    if (!stress_find_value(text, key, &v))
        return false;
    *out = (int)v;
    return true;
}

bool stress2_parse_dead(const char* text, DeadOutput* out)
{
    *out = {};
    const char* line = strstr(text, "DLQ kod=");
    if (line == NULL)
        return false;
    out->ok = strncmp(line, "DLQ kod=ok ", 11) == 0;
    return value_int(line, "broj", &out->count) && value_int(line, "ostecenih", &out->corrupted) &&
        value_int(line, "ponovo_ok", &out->resendOk) && value_int(line, "posle", &out->countAfter) &&
        value_int(text, "notify_min_ms", &out->minNotifyMs) && value_int(text, "ms", &out->elapsedMs);
}

static const char* sender_problem(const Stress2Config& c, const SenderOutput& s, const DeadOutput& d)
{
    if (s.ok != c.messages)
        return "servis nije prihvatio sve poruke";
    if (s.delivered != 0)
        return "stiglo je DELIVERED iako poruke niko ne cita";
    if (s.failed != c.messages + c.resend)
        return "broj obavestenja FAILED nije ocekivan";
    if (s.unexpected != 0)
        return "stiglo je neocekivano obavestenje";
    // Rok tece od slanja, a TestApp meri od odgovora, koji moze malo da kasni.
    if (d.minNotifyMs < 4 * c.timeoutMs - c.timeoutMs / 4)
        return "FAILED je stigao pre 4*T";
    if (!d.ok || d.count != c.messages)
        return "GetDeadLetters nije vratio sve poruke";
    if (d.corrupted != 0)
        return "sadrzaj poruke iz DLQ-a je ostecen";
    if (d.resendOk != c.resend)
        return "Resend nije prihvacen";
    if (d.countAfter != c.messages)
        return "ponovo poslate poruke nisu opet u DLQ";
    return NULL;
}

static const char* service_problem(const Stress2Config& c, const ServiceUsage& u)
{
    if (u.privateMax > c.privateLimit)
        return "Private Bytes je presao granicu";
    if (u.threadsMax > u.threadsBefore)
        return "broj niti je porastao";
    if (u.handlesMax > u.handlesBefore + HANDLE_SLACK)
        return "broj handle-ova je porastao";
    return NULL;
}

void stress2_evaluate(const Stress2Config& c, Stress2Result* r)
{
    r->reason[0] = '\0';
    const char* problem = sender_problem(c, r->sender, r->dead);
    if (problem != NULL)
        snprintf(r->reason, sizeof(r->reason), "%s", problem);
    for (int i = 0; i < STRESS2_SERVICES && problem == NULL; ++i) {
        if (r->services[i].used && (problem = service_problem(c, r->services[i])) != NULL)
            snprintf(r->reason, sizeof(r->reason), "servis %d: %s", i + 1, problem);
    }
    r->valid = problem == NULL;
}

int stress2_csv_header(char* buf, int cap)
{
    return snprintf(buf, (size_t)cap,
        "varijanta,poruka,velicina_B,T_ms,ishod,ok,failed,dlq,ponovo,dlq_posle,slanje_ms,najbrzi_failed_ms,ukupno_ms,"
        "s1_private_pre_mb,s1_private_max_mb,s1_niti_pre,s1_niti_max,s1_handle_pre,s1_handle_max,s1_cpu_s,"
        "s2_private_pre_mb,s2_private_max_mb,s2_niti_pre,s2_niti_max,s2_handle_pre,s2_handle_max,s2_cpu_s");
}

// Polja servisa koji varijanta nema ostaju prazna, da se ne protumace kao izmerena nula.
int stress2_csv_row(const Stress2Config& c, const Stress2Result& r, char* buf, int cap)
{
    const SenderOutput& s = r.sender;
    const DeadOutput& d = r.dead;
    int n = snprintf(buf, (size_t)cap, "%s,%d,%d,%d,%s,%d,%d,%d,%d,%d,%.1f,%d,%d",
        c.name, c.messages, c.size, c.timeoutMs, r.valid ? "PASS" : "FAIL", s.ok, s.failed, d.count, d.resendOk,
        d.countAfter, (double)(s.lastSendUs - s.firstSendUs) / 1000.0, d.minNotifyMs, d.elapsedMs);
    for (int i = 0; i < STRESS2_SERVICES; ++i) {
        const ServiceUsage& u = r.services[i];
        if (n < 0 || n >= cap)
            return n;
        if (u.used)
            n += snprintf(buf + n, (size_t)(cap - n), ",%.1f,%.1f,%d,%d,%d,%d,%.2f", (double)u.privateBefore / MB,
                (double)u.privateMax / MB, u.threadsBefore, u.threadsMax, u.handlesBefore, u.handlesMax,
                (double)u.cpuMs / 1000.0);
        else
            n += snprintf(buf + n, (size_t)(cap - n), ",,,,,,,");
    }
    return n;
}
