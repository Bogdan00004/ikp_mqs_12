// buffer_pool.cpp - PRAZNA IMPLEMENTACIJA. Prvi deo je zamenjuje pravom u koraku 1.1.
#include "buffer_pool.h"

bool      pool_init(int blocks) { (void)blocks; return false; }
void      pool_destroy() {}
MsgBlock* pool_acquire() { return NULL; }
void      block_addref(MsgBlock* b) { (void)b; }
void      block_release(MsgBlock* b) { (void)b; }
