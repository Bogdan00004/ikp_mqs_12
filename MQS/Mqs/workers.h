// workers.h - 4 radnika koji salju odgovore i isporuke (korak 1.6, prvi deo). Poglavlje 3.3 plana.
#pragma once
#include "mqs_types.h"

void job_post(const Job& j);                 // ring_push(g_jobs, &j); zovu samo TV, TD i TT

bool workers_start();
void workers_wake();                         // ring_close(g_jobs)
int  workers_handles(HANDLE* out, int max);
void workers_destroy();
