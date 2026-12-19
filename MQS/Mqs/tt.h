// tt.h - nit TT: tajmer za rokove potvrda
// Ceka do prvog roka iz Pending-a; posle isteka zadaje ponovno slanje (PO) ili poruku
// premesta u DLQ i javlja FAILED posiljaocu.
#pragma once
#include "common.h"

bool tt_start();                             // posle Pending-a, DLQ-a, PO i radnika
void tt_wake();                              // SetEvent(evTimer); posle g_shutdown nit zavrsi
int  tt_handles(HANDLE* out, int max);       // vraca broj upisanih
void tt_destroy();                           // posle cekanja na nit
