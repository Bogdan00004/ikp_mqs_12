// stress2_stats.h - provera ishoda stress testa 2 i CSV red (bez poziva operativnog sistema)
#pragma once
#include "stress_stats.h"

constexpr int STRESS2_SERVICES = 2;

// Stanje jednog servisa pre opterecenja i najvece vrednosti izmerene tokom njega.
struct ServiceUsage {
    bool      used;                        // false: varijanta nema taj servis
    long long privateBefore;
    long long privateMax;
    int       threadsBefore;
    int       threadsMax;
    int       handlesBefore;
    int       handlesMax;
    long long cpuMs;                       // procesorsko vreme tokom opterecenja
};

// Linija "DLQ" i najkrace obavestenje iz izlaza "TestApp sender ... dlq=<broj>".
struct DeadOutput {
    bool ok;                               // servis je prihvatio GetDeadLetters
    int  count;
    int  corrupted;
    int  resendOk;
    int  countAfter;                       // posle Resend-a i novih obavestenja
    int  minNotifyMs;
    int  elapsedMs;
};

struct Stress2Config {
    const char* name;                      // naziv varijante u CSV
    int         messages;
    int         size;
    int         timeoutMs;                 // T
    int         resend;                    // koliko poruka iz DLQ-a se salje ponovo
    long long   privateLimit;              // najvise Private Bytes po servisu
};

struct Stress2Result {
    bool         valid;
    char         reason[160];
    SenderOutput sender;
    DeadOutput   dead;
    ServiceUsage services[STRESS2_SERVICES];
};

bool stress2_parse_dead(const char* text, DeadOutput* out);

// Upisuje valid i reason na osnovu ostalih polja.
void stress2_evaluate(const Stress2Config& config, Stress2Result* r);

int stress2_csv_header(char* buf, int cap);
int stress2_csv_row(const Stress2Config& config, const Stress2Result& r, char* buf, int cap);
