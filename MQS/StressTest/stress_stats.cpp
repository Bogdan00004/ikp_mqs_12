// stress_stats.cpp - obrada izlaza TestApp procesa i racunanje propusnosti
#include "stress_stats.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

constexpr int MAX_MEDIAN_VALUES = 64;

bool stress_find_value(const char* text, const char* key, long long* out)
{
    size_t keyLen = strlen(key);
    const char* p = text;
    while ((p = strstr(p, key)) != NULL) {
        bool startsToken = p == text || p[-1] == ' ' || p[-1] == '\n';
        if (startsToken && p[keyLen] == '=') {
            const char* number = p + keyLen + 1;
            char* end = NULL;
            long long value = strtoll(number, &end, 10);
            if (end == number)
                return false;
            *out = value;
            return true;
        }
        ++p;
    }
    return false;
}

static bool value_int(const char* text, const char* key, int* out)
{
    long long v = 0;
    if (!stress_find_value(text, key, &v))
        return false;
    *out = (int)v;
    return true;
}

bool stress_parse_sender(const char* text, SenderOutput* out)
{
    *out = {};
    if (strstr(text, "SENDER poslato=") == NULL || strstr(text, "MERENJE prvo_slanje_us=") == NULL)
        return false;
    if (!value_int(text, "poslato", &out->sent) || !value_int(text, "ok", &out->ok) ||
        !value_int(text, "no_buffer", &out->noBuffer) || !value_int(text, "delivered", &out->delivered) ||
        !value_int(text, "failed", &out->failed) || !value_int(text, "neocekivano", &out->unexpected) ||
        !value_int(text, "ponovljeno", &out->retries) ||
        !stress_find_value(text, "prvo_slanje_us", &out->firstSendUs) ||
        !stress_find_value(text, "poslednje_slanje_us", &out->lastSendUs) ||
        !stress_find_value(text, "poslednje_obavestenje_us", &out->lastNotifyUs))
        return false;
    out->otherCodes = out->sent - out->ok - out->noBuffer;
    return true;
}

bool stress_parse_receiver(const char* text, ReceiverOutput* out)
{
    *out = {};
    if (strstr(text, "RECEIVER pretplata=") == NULL || strstr(text, "MERENJE prvo_us=") == NULL)
        return false;
    out->subscribed = strstr(text, "RECEIVER pretplata=ok ") != NULL;
    if (!value_int(text, "primljeno", &out->received) || !value_int(text, "razlicitih", &out->distinct) ||
        !value_int(text, "ostecenih", &out->corrupted) || !value_int(text, "van_opsega", &out->outOfRange) ||
        !stress_find_value(text, "prvo_us", &out->firstUs) || !stress_find_value(text, "poslednje_us", &out->lastUs))
        return false;
    return true;
}

// Prvi razlog zbog kojeg pokretanje jedne strane reda nije vazece; NULL ako je sve u redu.
static const char* queue_problem(const SenderOutput& s, const ReceiverOutput& r, int perQueue, bool needAck)
{
    if (!r.subscribed)
        return "primalac nije pretplacen";
    if (s.ok != perQueue)
        return "servis nije prihvatio sve poruke";
    if (needAck && s.failed != 0)
        return "servis je javio da poruke nisu isporucene";
    if (r.distinct != perQueue)
        return "primalac nije dobio sve poruke";
    if (r.received != r.distinct)
        return "primalac je dobio duplikate";
    if (r.corrupted != 0)
        return "sadrzaj poruke je ostecen";
    if (r.outOfRange != 0)
        return "messageId je van opsega koji primalac prati";
    if (s.unexpected != 0)
        return "stiglo je neocekivano obavestenje";
    if (needAck) {
        if (s.delivered != perQueue)
            return "nisu stigla sva obavestenja o isporuci";
    }
    else if (s.delivered != 0 || s.failed != 0) {
        return "stigla su obavestenja iako potvrda nije trazena";
    }
    return NULL;
}

void stress_evaluate(const SenderOutput* senders, const ReceiverOutput* receivers, int queues, int perQueue,
    bool needAck, RunMetrics* out)
{
    *out = {};
    out->valid = true;

    long long firstSend = 0;
    long long lastSend = 0;
    long long lastEnd = 0;
    for (int i = 0; i < queues; ++i) {
        const SenderOutput& s = senders[i];
        const ReceiverOutput& r = receivers[i];
        out->delivered += r.distinct;
        out->rejected += s.noBuffer;
        out->failedNotify += s.failed;
        out->retries += s.retries;

        const char* problem = queue_problem(s, r, perQueue, needAck);
        if (problem != NULL && out->valid) {
            out->valid = false;
            snprintf(out->reason, sizeof(out->reason), "red %d: %s", i + 1, problem);
        }

        if (i == 0 || s.firstSendUs < firstSend)
            firstSend = s.firstSendUs;
        if (s.lastSendUs > lastSend)
            lastSend = s.lastSendUs;
        long long end = needAck ? s.lastNotifyUs : r.lastUs;
        if (end > lastEnd)
            lastEnd = end;
    }

    if (!out->valid)
        return;
    if (firstSend <= 0 || lastEnd <= firstSend || lastSend < firstSend) {
        out->valid = false;
        snprintf(out->reason, sizeof(out->reason), "izmerena vremena nisu ispravna");
        return;
    }
    out->seconds = (double)(lastEnd - firstSend) / 1000000.0;
    out->sendSeconds = (double)(lastSend - firstSend) / 1000000.0;
    out->perSecond = (double)out->delivered / out->seconds;
}

double stress_median(const double* values, int count)
{
    if (count <= 0 || count > MAX_MEDIAN_VALUES)
        return 0.0;
    double sorted[MAX_MEDIAN_VALUES] = {};
    for (int i = 0; i < count; ++i) {
        int j = i;
        while (j > 0 && sorted[j - 1] > values[i]) {
            sorted[j] = sorted[j - 1];
            --j;
        }
        sorted[j] = values[i];
    }
    if (count % 2 == 1)
        return sorted[count / 2];
    return (sorted[count / 2 - 1] + sorted[count / 2]) / 2.0;
}

void stress_summarize(const StressConfig& config, const RunMetrics* runs, int count, StressSummary* out)
{
    *out = {};
    out->runs = count;
    out->messages = (long long)config.perQueue * config.queues;

    double ms[MAX_MEDIAN_VALUES] = {};
    double sendMs[MAX_MEDIAN_VALUES] = {};
    double perSecond[MAX_MEDIAN_VALUES] = {};
    double retries[MAX_MEDIAN_VALUES] = {};
    double cpu[MAX_MEDIAN_VALUES] = {};
    int valid = 0;
    for (int i = 0; i < count && valid < MAX_MEDIAN_VALUES; ++i) {
        const RunMetrics& r = runs[i];
        if (!r.valid)
            continue;
        ms[valid] = r.seconds * 1000.0;
        sendMs[valid] = r.sendSeconds * 1000.0;
        perSecond[valid] = r.perSecond;
        retries[valid] = (double)r.retries;
        cpu[valid] = (double)r.mqsCpuMs / 1000.0;
        if (valid == 0 || r.perSecond < out->minPerSecond)
            out->minPerSecond = r.perSecond;
        if (r.perSecond > out->maxPerSecond)
            out->maxPerSecond = r.perSecond;
        double privateMb = (double)r.mqsPrivateBytes / (1024.0 * 1024.0);
        if (privateMb > out->maxMqsPrivateMb)
            out->maxMqsPrivateMb = privateMb;
        if (r.mqsThreads > out->maxMqsThreads)
            out->maxMqsThreads = r.mqsThreads;
        if (r.mqsHandles > out->maxMqsHandles)
            out->maxMqsHandles = r.mqsHandles;
        ++valid;
    }
    out->validRuns = valid;
    out->medianMs = stress_median(ms, valid);
    out->medianSendMs = stress_median(sendMs, valid);
    out->medianPerSecond = stress_median(perSecond, valid);
    out->medianRetries = stress_median(retries, valid);
    out->medianMqsCpuSeconds = stress_median(cpu, valid);
}

int stress_csv_header(char* buf, int cap)
{
    return snprintf(buf, (size_t)cap,
        "poruka_po_redu,velicina_B,potvrda,redova,pokretanja,validnih,poruka_ukupno,medijana_ms,"
        "medijana_slanje_ms,medijana_poruka_s,min_poruka_s,max_poruka_s,ponovljeno,mqs_cpu_s,mqs_private_mb,"
        "mqs_niti,mqs_handle");
}

int stress_csv_row(const StressConfig& config, const StressSummary& s, char* buf, int cap)
{
    return snprintf(buf, (size_t)cap, "%d,%d,%d,%d,%d,%d,%lld,%.1f,%.1f,%.0f,%.0f,%.0f,%.0f,%.2f,%.1f,%d,%d",
        config.perQueue, config.size, config.needAck ? 1 : 0, config.queues, s.runs, s.validRuns, s.messages,
        s.medianMs, s.medianSendMs, s.medianPerSecond, s.minPerSecond, s.maxPerSecond, s.medianRetries,
        s.medianMqsCpuSeconds, s.maxMqsPrivateMb, s.maxMqsThreads, s.maxMqsHandles);
}