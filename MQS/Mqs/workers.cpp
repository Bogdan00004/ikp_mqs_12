// workers.cpp - PRAZNA IMPLEMENTACIJA
#include "workers.h"

void job_post(const Job& j) { (void)j; }

bool workers_start() { return true; }
void workers_wake() {}
int  workers_handles(HANDLE* out, int max) { (void)out; (void)max; return 0; }
void workers_destroy() {}
