// tt.h - nit TT: tajmer za rokove potvrda (korak 2.7, drugi deo).
#pragma once
#include "common.h"

bool tt_start();
void tt_wake();                              // SetEvent(evTimer)
int  tt_handles(HANDLE* out, int max);
void tt_destroy();
