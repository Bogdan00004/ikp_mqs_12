// ring_buffer.h - Fifo i Ring (korak 1.2, prvi deo). Poglavlje 3.3 plana.
#pragma once
#include "common.h"

struct Fifo;                                 // bez zakljucavanja; zastitu daje vlasnik
Fifo* fifo_create(int itemSize, int initial);
bool  fifo_push_back(Fifo* f, const void* item);
bool  fifo_push_front(Fifo* f, const void* item);
bool  fifo_pop_front(Fifo* f, void* out);    // false kad je prazan
int   fifo_count(const Fifo* f);
void  fifo_destroy(Fifo* f);

struct Ring;                                 // Fifo + kriticna sekcija + semafori
Ring* ring_create(int itemSize, int initial, int maxItems);
bool  ring_push(Ring* r, const void* item);  // ceka dok je pun na maxItems; false kad je zatvoren
bool  ring_pop(Ring* r, void* out);          // ceka dok je prazan; false kad je zatvoren
void  ring_close(Ring* r);                   // budi sve koji cekaju (gasenje)
void  ring_destroy(Ring* r, void (*drop)(void* item));        // drop za stavke koje su ostale
