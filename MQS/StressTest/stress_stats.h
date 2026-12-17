// stress_stats.h - obrada izlaza TestApp procesa i racunanje propusnosti (bez poziva operativnog sistema)
#pragma once

// Podaci koje ispisuje "TestApp sender" (linije SENDER i MERENJE).
struct SenderOutput {
    int       sent;
    int       ok;
    int       noBuffer;
    int       otherCodes;                  // sve sto servis nije prihvatio, osim R_NO_BUFFER
    int       delivered;
    int       failed;
    int       unexpected;
    int       retries;
    long long firstSendUs;
    long long lastSendUs;
    long long lastNotifyUs;
};

// Podaci koje ispisuje "TestApp receiver" (linije RECEIVER i MERENJE).
struct ReceiverOutput {
    bool      subscribed;
    int       received;
    int       distinct;
    int       corrupted;
    int       outOfRange;
    long long firstUs;
    long long lastUs;
};

// Trazi "kljuc=broj" u tekstu; kljuc mora da pocinje na pocetku reda ili iza razmaka, da
// "ms" ne bi pogodio "notify_min_ms".
bool stress_find_value(const char* text, const char* key, long long* out);

bool stress_parse_sender(const char* text, SenderOutput* out);
bool stress_parse_receiver(const char* text, ReceiverOutput* out);

// Jedno pokretanje jedne konfiguracije.
struct RunMetrics {
    bool      valid;
    char      reason[160];                 // zasto pokretanje nije vazece
    long long delivered;                   // zbir poruka koje su stigle do primalaca
    long long rejected;                    // poruke koje servis nije prihvatio ni posle ponavljanja
    long long failedNotify;                // obavestenja N_FAILED
    long long retries;                     // ponavljanja zbog punog pool-a
    double    seconds;                     // od prvog SendMessage do poslednje isporuke
    double    sendSeconds;                 // od prvog do kraja poslednjeg SendMessage
    double    perSecond;
    long long mqsCpuMs;                    // procesorsko vreme servisa tokom pokretanja
    long long mqsPrivateBytes;
    int       mqsThreads;
    int       mqsHandles;
};

// senders i receivers imaju po jedan element za svaki red.
void stress_evaluate(const SenderOutput* senders, const ReceiverOutput* receivers, int queues, int perQueue,
    bool needAck, RunMetrics* out);

double stress_median(const double* values, int count);

// Konfiguracija i zbir svih pokretanja iste konfiguracije.
struct StressConfig {
    int  perQueue;
    int  size;
    bool needAck;
    int  queues;
};

struct StressSummary {
    int       runs;
    int       validRuns;
    long long messages;                    // poruka u jednom pokretanju
    double    medianMs;
    double    medianSendMs;
    double    medianPerSecond;
    double    minPerSecond;
    double    maxPerSecond;
    double    medianRetries;
    double    medianMqsCpuSeconds;
    double    maxMqsPrivateMb;
    int       maxMqsThreads;
    int       maxMqsHandles;
};

// Medijane se racunaju samo nad vazecim pokretanjima.
void stress_summarize(const StressConfig& config, const RunMetrics* runs, int count, StressSummary* out);

int stress_csv_header(char* buf, int cap);
int stress_csv_row(const StressConfig& config, const StressSummary& summary, char* buf, int cap);