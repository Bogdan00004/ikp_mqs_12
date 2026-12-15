#pragma once
#include "mqs_types.h"

bool      pool_init(int blocks);
void      pool_destroy();
MsgBlock* pool_acquire();                    // refs = 1; NULL kad je pool pun
void      block_addref(MsgBlock* b);
void      block_release(MsgBlock* b);        // poslednji drzalac vraca blok u pool
int       pool_free_count();                 // broj slobodnih blokova (za testove i nadzor)