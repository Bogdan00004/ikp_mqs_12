// link.h - veza izmedju servisa, niti TS i TV 
#pragma once
#include "common.h"

bool link_start();
void link_wake();                            // shutdown soketa veze
int  link_handles(HANDLE* out, int max);
void link_destroy();
