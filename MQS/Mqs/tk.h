// tk.h - nit TK: select nad procesima, cita zahteve
// Svaki modul sa nitima ima isti oblik, da main moze svima isto da upravlja.
#pragma once
#include "common.h"

bool tk_start();
void tk_wake();                              // budi nit iz cekanja
int  tk_handles(HANDLE* out, int max);
void tk_destroy();                           // posle cekanja na niti

int  tk_local_port();                        // port na kome TK slusa (-1 ako ne slusa)
void request_drop(void* item);               // za ring_destroy(g_rq, ...): oslobadja blok zahteva koji je ostao