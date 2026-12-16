// workers.h - radnici (thread pool): procesima salju odgovore, obavestenja, isporuke i
// neisporucene poruke. Radnici skidaju poslove iz reda poslova i nikad ne upisuju u njega.
#pragma once
#include "mqs_types.h"

struct Client;

// Moduli koje radnici koriste. Servis prosledjuje prave funkcije (clients.h i queues.h),
// a test probne, pa radnici ne zavise od tih modula pri povezivanju.
struct WorkerDeps {
    Client* (*clientAcquire)(int connId);                     // NULL kad veze vise nema
    void    (*clientRelease)(Client* c);
    bool    (*clientSend)(Client* c, uint32_t type, const void* body, uint32_t bodyLen,
        const void* data, uint32_t dataLen);
    bool    (*queueTake)(int queueId, int* subscriberConnId, int* messageId, MsgBlock** block);
    void    (*queueFailed)(int queueId, int messageId);
};

// Upisuje posao u red poslova; zovu TK, TV, TD i TT. Za JOB_DEAD vlasnistvo nad snapshot-om
// prelazi na radnike, a ako posao ne moze da se upise (red je zatvoren), snapshot se oslobadja ovde.
void job_post(const Job& j);

// Oslobadja stavku koja je ostala u redu poslova; koristi se kao drop u ring_destroy.
void job_drop(void* item);

// Pokrece WORKER_COUNT niti nad redom poslova. Ako ne uspe, ni jedna nit ne ostaje, a red je zatvoren.
bool workers_start(Ring* jobs, const WorkerDeps& deps);
void workers_wake();                         // zatvara red poslova, pa niti zavrse
int  workers_handles(HANDLE* out, int max);  // vraca broj upisanih
void workers_destroy();                      // posle cekanja na niti