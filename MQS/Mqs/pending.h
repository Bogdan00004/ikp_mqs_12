// pending.h - poruke sa potvrdom koje cekaju ACK ili CONFIRM, i njihovi rokovi.
// Kljuc je (connId posiljaoca, queueId, messageId). Sve funkcije su bezbedne za vise niti:
// stite ih jedna kriticna sekcija, a u njoj nema slanja, ispisa ni cekanja.
// Pending drzi jednu referencu na blok svake poruke.
#pragma once
#include "mqs_types.h"

struct PendingKey { int connId; int queueId; int messageId; };      // 12 B, bez popune

enum PendingActionKind { PA_RESEND, PA_TO_DLQ };
struct PendingAction {              // sta TT treba da uradi posle isteka roka
    int        kind;                // PendingActionKind
    PendingKey key;
    int        sendNo;              // RESEND: koje je ovo slanje (2 do 4)
    MsgBlock*  block;               // jedna referenca prelazi na pozivaoca
};

// Pravi mapu, listu rokova i dogadjaj za TT. Zove je service.cpp pri pokretanju.
bool      pending_init();

// Oslobadja sve preostale poruke i njihove blokove. Zove se posle gasenja svih niti.
void      pending_destroy();

// Dodaje poruku sa sendCount = 1, bez roka (rok postavlja pending_arm posle slanja).
// local = true za poruku ka lokalnom redu. Uzima svoju referencu na blok.
// Vraca false ako kljuc vec postoji ili nema memorije. Zove TD.
bool      pending_add(const PendingKey* key, MsgBlock* block, bool local);

// Postavlja rok sada + T i stavlja poruku na kraj liste rokova. Vraca false ako poruke
// nema ili njen sendCount nije sendNo (poruka je u medjuvremenu obrisana ili ponovo poslata).
// Budi TT ako je rok postao prvi. Zove TD (lokalni red) i TS (posle slanja MSG).
bool      pending_arm(const PendingKey* key, int sendNo);

// Da li poruka postoji i da li je sendCount jednak sendNo. Zove TS pre slanja MSG.
bool      pending_exists(const PendingKey* key, int sendNo);

// Da li poruka postoji (provera duplikata). Zove TD.
bool      pending_has(const PendingKey* key);

// Brise poruku iz mape i liste i vraca referencu na blok. Vraca true ako je postojala.
// Zove TD (CONFIRM) i TV (ACK).
bool      pending_remove(const PendingKey* key);

// Obradjuje istekle rokove, najvise max akcija. Udaljena poruka sa sendCount < MAX_SENDS
// daje RESEND (rok se ponovo postavlja tek posle slanja); lokalna dobija novi rok bez akcije;
// posle MAX_SENDS slanja poruka izlazi iz Pending-a sa akcijom TO_DLQ. Vraca broj akcija.
// Zove TT.
int       pending_expire(PendingAction* out, int max);

// Rok prvog cvora (GetTickCount64), 0 kad je lista prazna. Zove TT.
ULONGLONG pending_next_deadline();

// Brise sve poruke procesa connId (proces se odjavio). Vraca broj obrisanih. Zove TD.
int       pending_remove_client(int connId);

// Auto-reset dogadjaj na koji ceka TT (postavlja se kad se pojavi raniji rok).
HANDLE    pending_timer_event();

// Broj poruka u Pending-u (za testove i nadzor).
int       pending_count();
