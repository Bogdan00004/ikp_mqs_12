// td.h - nit TD: obradjuje zahteve iz RQ
// Jedina nit koja skida zahteve. Radi sa lokalnim i udaljenim redovima; SEND i RESEND ka
// redu koji nije ni lokalan ni udaljen dobijaju R_UNKNOWN_QUEUE.
#pragma once
#include "common.h"

bool td_start();                             // posle redova, Pending-a, DLQ-a i radnika
void td_wake();                              // zatvara RQ, pa nit zavrsi
int  td_handles(HANDLE* out, int max);       // vraca broj upisanih
void td_destroy();                           // posle cekanja na nit
