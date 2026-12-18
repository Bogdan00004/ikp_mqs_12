// remote_queues.h - spisak redova koji postoje na drugom servisu.
// Upisuje ga TV kad stigne HELLO, a cita TD za zahteve ka redu koji nije lokalan,
// pa ga stiti SRWLOCK. Spisak se pamti i dok je veza u prekidu.
#pragma once
#include "common.h"

// Pravi prazan spisak. Zove je servis pri pokretanju.
bool remote_init();

// Oslobadja spisak. Zove se posle gasenja svih niti.
void remote_destroy();

// Zamenjuje ceo spisak. Vraca false kad nema memorije; tada ostaje stari spisak. Zove TV.
bool remote_set(const int* ids, int n);

// Da li red postoji na drugom servisu. Zove TD.
bool remote_has(int queueId);

// Da li se neki od ID-jeva nalazi i u lokalnim redovima (veza se tada odbija). Zove TV.
bool remote_conflicts_with_local(const int* ids, int n);
