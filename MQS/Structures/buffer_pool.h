#pragma once
#include "mqs_types.h"

bool      pool_init(int blocks);
void      pool_destroy();
MsgBlock* pool_acquire();                    // refs = 1; NULL kad je pool pun
void      block_addref(MsgBlock* b);
void      block_release(MsgBlock* b);        // poslednji drzalac vraca blok u pool
int       pool_free_count();                 // broj slobodnih blokova (za testove i nadzor)

// Spisak neisporucenih poruka koji TD predaje radniku (JOB_DEAD). Svaka stavka nosi jednu
// referencu na blok. Pravi se i oslobadja samo ovim funkcijama
DeadSnapshot* dead_snapshot_create(int count);        // stavke su prazne (block = NULL); NULL kad nema memorije
void          dead_snapshot_release(DeadSnapshot* s); // block_release za svaku stavku sa blokom, pa oslobadja niz i strukturu