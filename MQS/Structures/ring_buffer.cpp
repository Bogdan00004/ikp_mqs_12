// ring_buffer.cpp - PRAZNA IMPLEMENTACIJA. Prvi deo je zamenjuje pravom u koraku 1.2.
#include "ring_buffer.h"

Fifo* fifo_create(int itemSize, int initial) { (void)itemSize; (void)initial; return NULL; }
bool  fifo_push_back(Fifo* f, const void* item) { (void)f; (void)item; return false; }
bool  fifo_push_front(Fifo* f, const void* item) { (void)f; (void)item; return false; }
bool  fifo_pop_front(Fifo* f, void* out) { (void)f; (void)out; return false; }
int   fifo_count(const Fifo* f) { (void)f; return 0; }
void  fifo_destroy(Fifo* f) { (void)f; }

Ring* ring_create(int itemSize, int initial, int maxItems) { (void)itemSize; (void)initial; (void)maxItems; return NULL; }
bool  ring_push(Ring* r, const void* item) { (void)r; (void)item; return false; }
bool  ring_pop(Ring* r, void* out) { (void)r; (void)out; return false; }
void  ring_close(Ring* r) { (void)r; }
void  ring_destroy(Ring* r, void (*drop)(void* item)) { (void)r; (void)drop; }
