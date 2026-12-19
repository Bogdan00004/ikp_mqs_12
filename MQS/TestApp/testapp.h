// testapp.h - komande probne aplikacije za procese (sender, receiver, dead, resend)
#pragma once
#include "common.h"
#include "protocol.h"

// Sadrzaj poruke je odredjen brojem poruke i velicinom, pa primalac i DLQ lista mogu da provere
// da li je stigao neizmenjen.
void testapp_fill(char* p, int messageId, int size);
bool testapp_check(const char* p, int messageId, int size);

constexpr int RESULT_CODES = R_LINK_DOWN + 1;

// Naziv koda iz ResultCode ili MQS_ERR_*: ok, duplicate, greska_veze...
const char* testapp_code_name(int code);

//  sender

struct SenderArgs {
    int  port;
    int  queueId;
    int  count;
    int  size;
    bool needAck;
    int  firstId;                  // messageId prve poruke; svaka sledeca je za 1 veca
    int  waitMs;                   // koliko se posle slanja ceka na obavestenja
    int  repeatCount;              // koliko se prvih poruka posalje jos jednom (isti messageId)
    int  retryMs;                  // > 0: kad je pool pun (R_NO_BUFFER) poruka se ponavlja posle toliko ms
    bool deadCheck;                // posle obavestenja cita svoj DLQ i ponovo salje deadResend poruka iz njega
    int  deadResend;               // koliko prvih poruka iz DLQ-a se salje ponovo (Resend)
    int  deadPauseMs;              // pauza pre citanja DLQ-a
};

struct SenderReport {
    bool  connected;
    int   sent;                    // broj poziva SendMessage
    int   codes[RESULT_CODES];     // koliko puta se vratio koji ResultCode
    int   connErrors;              // MQS_ERR_CONNECTION
    int   timeouts;                // MQS_ERR_TIMEOUT
    int   argErrors;               // MQS_ERR_ARGUMENT
    int   otherCodes;              // sve ostalo (ne bi trebalo da se desi)
    int   expectedNotify;          // poruke sa potvrdom koje je servis prihvatio
    int   delivered;
    int   failed;
    int   unexpectedNotify;        // obavestenje za nepoznatu poruku ili drugi put za istu
    DWORD minNotifyMs;             // najkrace vreme od odgovora na SendMessage do obavestenja
    DWORD elapsedMs;
    int   retries;                 // koliko puta je poruka ponovljena zbog R_NO_BUFFER
    long long firstSendUs;         // trenutak pre prvog SendMessage (mikrosekunde, isti sat u svim procesima)
    long long lastSendUs;          // trenutak posle poslednjeg SendMessage
    long long lastNotifyUs;        // trenutak poslednjeg ocekivanog obavestenja; 0 ako ga nije bilo
    int   deadCode;                // deadCheck: kod prvog GetDeadLetters
    int   deadCount;               // broj poruka u DLQ-u posle obavestenja
    int   deadCorrupted;           // poruke iz DLQ-a ciji sadrzaj ne odgovara
    int   resendOk;                // Resend koji je vratio R_OK
    int   deadAfter;               // broj poruka u DLQ-u posle ponovnih slanja i njihovih obavestenja
};

// false: nema veze sa servisom.
bool testapp_send(const SenderArgs& args, SenderReport* out);
int  testapp_format_sender(const SenderReport& r, char* buf, int cap);
int  testapp_format_sender_timing(const SenderReport& r, char* buf, int cap);
int  testapp_format_sender_dead(const SenderReport& r, char* buf, int cap);

//  receiver

struct ReceiverArgs {
    int  port;
    int  queueId;
    bool block;                    // povratni poziv se nikad ne vraca (primalac koji ne cita)
    int  expected;                 // 0: ne zavrsava se po broju poruka
    int  idleMs;                   // zavrsava kad toliko dugo nista ne stigne (posle prve poruke)
    int  totalMs;                  // najduze trajanje
    int  delayMs;                  // koliko povratni poziv kasni pre povratka
    bool announce;                 // posle uspesne pretplate ispisuje liniju "RECEIVER spreman"
};

struct ReceiverReport {
    bool  connected;
    int   subscribeCode;           // ResultCode ili MQS_ERR_*
    int   received;
    int   distinct;                // razlicitih messageId
    int   duplicates;              // messageId koji je vec stigao
    int   disordered;              // messageId manji od prethodnog
    int   corrupted;               // sadrzaj ne odgovara poruci
    int   outOfRange;              // messageId van opsega koji se prati
    DWORD elapsedMs;
    long long firstUs;             // trenutak prve poruke (mikrosekunde, isti sat u svim procesima); 0 ako nije stigla
    long long lastUs;              // trenutak poslednje poruke
};

bool testapp_receive(const ReceiverArgs& args, ReceiverReport* out);
int  testapp_format_receiver(const ReceiverReport& r, char* buf, int cap);
int  testapp_format_receiver_timing(const ReceiverReport& r, char* buf, int cap);

//  dead i resend

struct DeadReport {
    bool connected;
    int  code;
    int  count;
    int  corrupted;
};

typedef void (*DeadItemFn)(int messageId, int size, void* ctx);

// onItem (moze NULL) se zove za svaku poruku iz DLQ-a.
bool testapp_dead(int port, int queueId, DeadItemFn onItem, void* ctx, DeadReport* out);
int  testapp_format_dead(int queueId, const DeadReport& r, char* buf, int cap);

bool testapp_resend(int port, int queueId, int messageId, int* code);

// Obrada komandne linije; vraca izlazni kod procesa:
// 0 uspeh, 1 neispravni argumenti, 2 nema veze sa servisom, 3 servis je odbio zahtev.
int testapp_run(int argc, char** argv);