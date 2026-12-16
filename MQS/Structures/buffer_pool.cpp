// buffer_pool.cpp - buffer pool fiksne velicine 
//
// Ceo niz blokova se zauzima jednim pozivom. Slobodni blokovi su povezani u listu:
// dok je blok slobodan, njegov data niz se ne koristi, pa u prvih sizeof(MsgBlock*)
// bajtova cuvamo pokazivac na sledeci slobodan blok.
#include "buffer_pool.h"
#include <stdlib.h>
#include <string.h>

static MsgBlock* s_blocks = NULL;   // ceo niz blokova
static int              s_total = 0;      // koliko blokova ima u nizu
static MsgBlock* s_free = NULL;   // pocetak liste slobodnih
static int              s_freeCount = 0;
static CRITICAL_SECTION s_cs;                 // stiti s_free i s_freeCount

static MsgBlock* get_next(const MsgBlock* b)
{
    MsgBlock* next;
    memcpy(&next, b->data, sizeof(next));
    return next;
}

static void set_next(MsgBlock* b, MsgBlock* next)
{
    memcpy(b->data, &next, sizeof(next));
}

bool pool_init(int blocks)
{
    if (s_blocks != NULL || blocks <= 0)      // vec inicijalizovan ili los argument
        return false;

    s_blocks = (MsgBlock*)malloc((size_t)blocks * sizeof(MsgBlock));
    if (s_blocks == NULL)
        return false;

    InitializeCriticalSection(&s_cs);
    s_total = blocks;

    // Vezi sve blokove u listu: blok 0 -> blok 1 -> ... -> poslednji -> NULL.
    for (int i = 0; i < blocks; ++i) {
        s_blocks[i].refs = 0;
        s_blocks[i].size = 0;
        set_next(&s_blocks[i], (i + 1 < blocks) ? &s_blocks[i + 1] : NULL);
    }
    s_free = &s_blocks[0];
    s_freeCount = blocks;
    return true;
}

void pool_destroy()
{
    if (s_blocks == NULL)
        return;
    DeleteCriticalSection(&s_cs);
    free(s_blocks);
    s_blocks = NULL;
    s_total = 0;
    s_free = NULL;
    s_freeCount = 0;
}

MsgBlock* pool_acquire()
{
    MsgBlock* b = NULL;

    EnterCriticalSection(&s_cs);
    if (s_free != NULL) {
        b = s_free;
        s_free = get_next(b);
        --s_freeCount;
    }
    LeaveCriticalSection(&s_cs);

    if (b != NULL) {           // blok je sada samo nas, pa ovde nema zakljucavanja
        b->refs = 1;
        b->size = 0;
    }
    return b;
}

void block_addref(MsgBlock* b)
{
    InterlockedIncrement(&b->refs);
}

void block_release(MsgBlock* b)
{
    if (b == NULL)
        return;
    if (InterlockedDecrement(&b->refs) != 0)   // jos neko drzi blok
        return;

    // Poslednji drzalac: vrati blok na pocetak liste slobodnih.
    EnterCriticalSection(&s_cs);
    set_next(b, s_free);
    s_free = b;
    ++s_freeCount;
    LeaveCriticalSection(&s_cs);
}

int pool_free_count()
{
    EnterCriticalSection(&s_cs);
    int n = s_freeCount;
    LeaveCriticalSection(&s_cs);
    return n;
}

DeadSnapshot* dead_snapshot_create(int count)
{
    if (count < 0)
        return NULL;

    DeadSnapshot* s = (DeadSnapshot*)malloc(sizeof(DeadSnapshot));
    if (s == NULL)
        return NULL;

    s->count = count;
    s->items = NULL;
    if (count > 0) {
        s->items = (DeadItem*)calloc((size_t)count, sizeof(DeadItem));
        if (s->items == NULL) {
            free(s);
            return NULL;
        }
    }
    return s;
}

void dead_snapshot_release(DeadSnapshot* s)
{
    if (s == NULL)
        return;
    for (int i = 0; i < s->count; ++i)
        block_release(s->items[i].block);       // block_release(NULL) ne radi nista
    free(s->items);
    free(s);
}