// td.h - nit TD: obradjuje zahteve iz RQ (korak 2.4, drugi deo).
#pragma once
#include "common.h"

bool td_start();
void td_wake();
int  td_handles(HANDLE* out, int max);
void td_destroy();
