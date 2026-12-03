// hash_map.h - HashMapa (korak 2.1, drugi deo). Poglavlje 3.4 plana.
// Bez zakljucavanja; kljuc je blok od keySize bajtova (samo int32 polja, bez popune).
#pragma once
#include "common.h"

struct HashMap;
HashMap* hm_create(int keySize, int initialBuckets);
void*    hm_get(HashMap* m, const void* key);
bool     hm_put(HashMap* m, const void* key, void* value);   // false ako kljuc vec postoji
void*    hm_remove(HashMap* m, const void* key);             // vraca vrednost ili NULL
int      hm_count(const HashMap* m);
void     hm_foreach(HashMap* m, void (*fn)(const void* key, void* value, void* ctx), void* ctx);
void     hm_destroy(HashMap* m);
