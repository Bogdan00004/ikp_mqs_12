// dlq.h - red neisporucenih poruka (Dead Letter Queue).
// Za svaki red cuva poruke po (connId posiljaoca, messageId), u redosledu dodavanja.
// Sve funkcije su bezbedne za vise niti (jedna kriticna sekcija). DLQ drzi jednu
// referencu na blok svake poruke.
#pragma once
#include "mqs_types.h"

typedef bool (*DlqClientExistsFn)(int connId);

// Pravi praznu DLQ. clientExists kaze da li je proces jos povezan (NULL = uvek jeste);
// servis prosledjuje proveru preko tabele klijenata, a testovi svoju.
bool          dlq_init(DlqClientExistsFn clientExists);

// Oslobadja sve stavke i blokove. Zove se posle gasenja svih niti.
void          dlq_destroy();

// Upisuje poruku i uzima svoju referencu na blok. Ako procesa vise nema ili je poruka
// vec u DLQ, nista ne upisuje i vraca false. Zove TT (posle poslednjeg isteka roka).
bool          dlq_add(int queueId, int connId, int messageId, MsgBlock* block);

// Spisak poruka procesa connId u redu queueId, po redosledu dodavanja, uz referencu na
// svaki blok. Prazan spisak kad nema poruka; NULL samo kad nema memorije.
// Spisak oslobadja radnik (dead_snapshot_release). Zove TD (GET_DEAD).
DeadSnapshot* dlq_snapshot(int queueId, int connId);

// Vadi poruku iz DLQ (za Resend); referenca na blok prelazi na pozivaoca.
// Vraca false ako je nema. Zove TD.
bool          dlq_take(int queueId, int connId, int messageId, MsgBlock** block);

// Brise poruku bez vracanja (kasni ACK ili kasna potvrda). Vraca true ako je postojala.
// Zove TD i TV.
bool          dlq_remove(int queueId, int connId, int messageId);

// Da li je poruka u DLQ (provera duplikata). Zove TD.
bool          dlq_has(int queueId, int connId, int messageId);

// Brise sve poruke procesa koji se odjavio. Vraca broj obrisanih. Zove TD.
int           dlq_purge_client(int connId);

// Ukupan broj poruka u DLQ (za testove i nadzor).
int           dlq_count();
