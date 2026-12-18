// queues.h - lokalni redovi.
// Tabela redova se pravi pri pokretanju i posle se ne menja, pa je queue_find bez
// zakljucavanja. Svaki red ima svoju kriticnu sekciju i najvise jednu isporuku u toku.
// Red drzi jednu referencu na blok svake poruke koja ceka ili je u isporuci.
#pragma once
#include "mqs_types.h"

struct LocalQueue;

struct QItem {                      // poruka u redu
    int       senderServiceId;      // servis na koji je posiljalac povezan
    int       senderConnId;         // ID veze posiljaoca na tom servisu
    int       messageId;
    bool      needAck;
    MsgBlock* block;
};

enum EnqueueResult {
    ENQ_ADDED,                      // upisana na kraj reda
    ENQ_DUPLICATE_WAITING,          // ista poruka vec ceka ili je u isporuci
    ENQ_DUPLICATE_DELIVERED,        // ista poruka je vec isporucena
    ENQ_NO_MEMORY                   // nije upisana
};

// Pravi redove sa zadatim ID-jevima. Vraca false ako se ID ponavlja ili nema memorije;
// tada ne ostaje nijedan red. Zove je servis pri pokretanju.
bool          queues_init(const int* ids, int n);

// Oslobadja redove i blokove poruka koje su ostale. Zove se posle gasenja svih niti.
void          queues_destroy();

// Red sa datim ID-jem ili NULL ako nije lokalan. Zovu TD i TV.
LocalQueue*   queue_find(int queueId);

// Upisuje poruku na kraj reda i uzima svoju referencu na blok (samo za ENQ_ADDED).
// Duplikat se trazi samo za poruke sa potvrdom, po (servis, veza, messageId); isporucene
// poruke se pamte 4*T. Zovu TD i TV.
EnqueueResult queue_enqueue(LocalQueue* q, const QItem* item);

// Postavlja pretplatnika. Vraca false ako ga red vec ima. Zove TD.
bool          queue_subscribe(LocalQueue* q, int connId);

// Skida pretplatu procesa u svim redovima; poruka cija je isporuka bila u toku vraca se
// na pocetak reda. Zove TD kad se proces odjavi.
void          queue_unsubscribe(int connId);

// Pod kriticnom sekcijom reda: ako red ima pretplatnika, nema isporuke u toku i nije prazan,
// skida poruku sa pocetka, postavlja "isporuka u toku" i vraca true (blok ima novu referencu).
// Zove radnik.
bool          queue_take_for_delivery(int queueId, int* subscriberConnId, int* messageId, MsgBlock** block);

// Vraca poruku na pocetak reda i skida oznaku "isporuka u toku". Mora da je zove ista nit
// koja je poruku uzela; javljanje za isporuku koja vise nije u toku se ignorise.
void          queue_delivery_failed(int queueId, int messageId);

// Potvrda pretplatnika connId za poruku u isporuci. Vraca true i predaje poruku u *item
// (referenca na blok prelazi na pozivaoca); false za zakasnelu ili nevazecu potvrdu. Zove TD.
bool          queue_confirm(LocalQueue* q, int connId, int messageId, QItem* item);

// Da li u redu ima poruka koje cekaju (bez one u isporuci). Zove TD.
bool          queue_has_waiting(LocalQueue* q);
