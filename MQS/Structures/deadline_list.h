// deadline_list.h - dvostruka lista rokova. Cvor je ugradjen u element (PendingMsg),
// pa lista nista ne zauzima. Bez zakljucavanja; zastitu daje vlasnik (Pending).
// Rokovi na listi ne opadaju: T je isto za sve, a vreme se cita u sekciji vlasnika.
#pragma once
#include "common.h"

struct DNode {
    DNode*    prev;
    DNode*    next;
    ULONGLONG deadline;     // GetTickCount64() u trenutku isteka roka
    bool      linked;       // true dok je cvor na listi
};

struct DList {
    DNode* head;            // najraniji rok
    DNode* tail;            // najkasniji rok
    int    count;
};

// Prazna lista. Zove je vlasnik pri pravljenju.
void   dl_init(DList* list);

// Priprema cvor (nepovezan). Zove se jednom, kad se element napravi.
void   dl_node_init(DNode* node);

// Dodaje cvor na kraj liste. Vraca false ako je cvor vec na nekoj listi.
bool   dl_push_back(DList* list, DNode* node);

// Skida cvor sa liste u O(1). Nepovezan cvor se mirno preskace (vraca false).
bool   dl_remove(DList* list, DNode* node);

// Prvi cvor (najraniji rok) ili NULL kad je lista prazna.
DNode* dl_first(const DList* list);

// Broj cvorova na listi.
int    dl_count(const DList* list);
