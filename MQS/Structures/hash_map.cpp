// hash_map.cpp - PRAZNA IMPLEMENTACIJA. Drugi deo je zamenjuje pravom u koraku 2.1.
// Prvi deo koristi HashMapu za tabelu klijenata (korak 1.4), pa je 2.1 prvi na redu u drugom delu.
#include "hash_map.h"

HashMap* hm_create(int keySize, int initialBuckets) { (void)keySize; (void)initialBuckets; return NULL; }
void*    hm_get(HashMap* m, const void* key) { (void)m; (void)key; return NULL; }
bool     hm_put(HashMap* m, const void* key, void* value) { (void)m; (void)key; (void)value; return false; }
void*    hm_remove(HashMap* m, const void* key) { (void)m; (void)key; return NULL; }
int      hm_count(const HashMap* m) { (void)m; return 0; }
void     hm_foreach(HashMap* m, void (*fn)(const void* key, void* value, void* ctx), void* ctx) { (void)m; (void)fn; (void)ctx; }
void     hm_destroy(HashMap* m) { (void)m; }
