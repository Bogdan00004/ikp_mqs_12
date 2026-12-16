// hash_map.h - HashMapa sa lancima. Bez zakljucavanja; zastitu daje onaj ko je poseduje.
// Kljuc je blok od keySize bajtova (samo int32 polja, bez popune) i mapa ga kopira.
// Vrednosti su pokazivaci koje mapa ne oslobadja i ne smeju biti NULL.
#pragma once
#include "common.h"

struct HashMap;
typedef uint32_t(*HmHashFn)(const void* key, int keySize);

HashMap* hm_create(int keySize, int initialBuckets);        // hash je FNV-1a; NULL pri losim argumentima
HashMap* hm_create_with_hash(int keySize, int initialBuckets, HmHashFn hash);   // za test kolizija
void* hm_get(HashMap* m, const void* key);                // NULL ako kljuca nema
bool     hm_put(HashMap* m, const void* key, void* value);   // false ako kljuc vec postoji
void* hm_remove(HashMap* m, const void* key);             // vraca vrednost ili NULL
int      hm_count(const HashMap* m);
void     hm_foreach(HashMap* m, void (*fn)(const void* key, void* value, void* ctx), void* ctx);   // fn ne sme da menja mapu
void     hm_destroy(HashMap* m);                             // oslobadja cvorove, ne i vrednosti