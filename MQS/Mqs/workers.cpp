// workers.cpp - PRAZNA IMPLEMENTACIJA. Prvi deo je zamenjuje pravom u koraku 1.6.
#include "workers.h"

void job_post(const Job& j) { (void)j; }

bool workers_start() { return true; }
void workers_wake() {}
int  workers_handles(HANDLE* out, int max) { (void)out; (void)max; return 0; }
void workers_destroy() {}
