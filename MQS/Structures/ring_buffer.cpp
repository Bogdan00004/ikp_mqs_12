// ring_buffer.cpp - Fifo i Ring 
//
// Fifo: prosirivi kruzni bafer bez zakljucavanja; zastitu daje onaj ko ga koristi.
// Ring: Fifo + kriticna sekcija + dva semafora + dogadjaj "closed". Ring se koristi
//       kao red izmedju niti (RQ, PO i red poslova).
#include "ring_buffer.h"
#include <stdlib.h>
#include <string.h>
#include <limits.h>

// ---------------------------------------------------------------- Fifo

struct Fifo {
    char* buf;          // capacity * itemSize bajtova
    int   itemSize;
    int   capacity;
    int   head;         // indeks prve stavke
    int   count;        // broj stavki
};

Fifo* fifo_create(int itemSize, int initial)
{
    if (itemSize <= 0 || initial <= 0)
        return NULL;

    Fifo* f = (Fifo*)malloc(sizeof(Fifo));
    if (f == NULL)
        return NULL;

    f->buf = (char*)malloc((size_t)itemSize * (size_t)initial);
    if (f->buf == NULL) {
        free(f);
        return NULL;
    }
    f->itemSize = itemSize;
    f->capacity = initial;
    f->head = 0;
    f->count = 0;
    return f;
}

// Kad je bafer pun, kapacitet se udvostruci: novi niz, stavke se prekopiraju
// redom pocev od head, pa je head posle toga 0.
static bool fifo_grow(Fifo* f)
{
    if (f->capacity > INT_MAX / 2)
        return false;

    int newCap = f->capacity * 2;
    char* nb = (char*)malloc((size_t)f->itemSize * (size_t)newCap);
    if (nb == NULL)
        return false;

    for (int i = 0; i < f->count; ++i) {
        int src = (f->head + i) % f->capacity;
        memcpy(nb + (size_t)i * f->itemSize, f->buf + (size_t)src * f->itemSize, f->itemSize);
    }
    free(f->buf);
    f->buf = nb;
    f->capacity = newCap;
    f->head = 0;
    return true;
}

bool fifo_push_back(Fifo* f, const void* item)
{
    if (f->count == f->capacity && !fifo_grow(f))
        return false;

    int idx = (f->head + f->count) % f->capacity;
    memcpy(f->buf + (size_t)idx * f->itemSize, item, f->itemSize);
    ++f->count;
    return true;
}

bool fifo_push_front(Fifo* f, const void* item)
{
    if (f->count == f->capacity && !fifo_grow(f))
        return false;

    f->head = (f->head - 1 + f->capacity) % f->capacity;
    memcpy(f->buf + (size_t)f->head * f->itemSize, item, f->itemSize);
    ++f->count;
    return true;
}

bool fifo_pop_front(Fifo* f, void* out)
{
    if (f->count == 0)
        return false;

    memcpy(out, f->buf + (size_t)f->head * f->itemSize, f->itemSize);
    f->head = (f->head + 1) % f->capacity;
    --f->count;
    return true;
}

int fifo_count(const Fifo* f)
{
    return f->count;
}

void fifo_destroy(Fifo* f)
{
    if (f == NULL)
        return;
    free(f->buf);
    free(f);
}

// ---------------------------------------------------------------- Ring

struct Ring {
    Fifo* fifo;
    CRITICAL_SECTION cs;          // stiti fifo
    HANDLE           semItems;    // broj stavki u baferu, pocetno 0
    HANDLE           semSpace;    // broj slobodnih mesta, pocetno maxItems
    HANDLE           evClosed;    // postavlja ga ring_close
    int              itemSize;
    bool             csReady;
};

static void ring_free_parts(Ring* r)
{
    if (r->semItems) CloseHandle(r->semItems);
    if (r->semSpace) CloseHandle(r->semSpace);
    if (r->evClosed) CloseHandle(r->evClosed);
    if (r->csReady)  DeleteCriticalSection(&r->cs);
    fifo_destroy(r->fifo);
    free(r);
}

Ring* ring_create(int itemSize, int initial, int maxItems)
{
    if (itemSize <= 0 || initial <= 0 || maxItems <= 0)
        return NULL;
    if (initial > maxItems)
        initial = maxItems;

    Ring* r = (Ring*)calloc(1, sizeof(Ring));
    if (r == NULL)
        return NULL;

    r->itemSize = itemSize;
    r->fifo = fifo_create(itemSize, initial);
    r->semItems = CreateSemaphore(NULL, 0, maxItems, NULL);
    r->semSpace = CreateSemaphore(NULL, maxItems, maxItems, NULL);
    r->evClosed = CreateEvent(NULL, TRUE, FALSE, NULL);      // TRUE = rucno resetovanje
    if (r->fifo == NULL || r->semItems == NULL || r->semSpace == NULL || r->evClosed == NULL) {
        ring_free_parts(r);
        return NULL;
    }
    InitializeCriticalSection(&r->cs);
    r->csReady = true;
    return r;
}

// Ceka na semafor, ali i na closed. Closed je prvi u nizu, pa pobedjuje kad su oba
// spremna (WaitForMultipleObjects vraca najmanji indeks). Vraca true samo ako smo
// dobili semafor.
static bool wait_sem_or_closed(Ring* r, HANDLE sem)
{
    HANDLE h[2] = { r->evClosed, sem };
    return WaitForMultipleObjects(2, h, FALSE, INFINITE) == WAIT_OBJECT_0 + 1;
}

bool ring_push(Ring* r, const void* item)
{
    if (!wait_sem_or_closed(r, r->semSpace))
        return false;                                 // zatvoren

    EnterCriticalSection(&r->cs);
    bool ok = fifo_push_back(r->fifo, item);
    LeaveCriticalSection(&r->cs);

    // Uspelo: javi da ima nova stavka. Nije uspelo (nema memorije): vrati mesto.
    ReleaseSemaphore(ok ? r->semItems : r->semSpace, 1, NULL);
    return ok;
}

bool ring_pop(Ring* r, void* out)
{
    if (!wait_sem_or_closed(r, r->semItems))
        return false;                                 // zatvoren

    EnterCriticalSection(&r->cs);
    bool ok = fifo_pop_front(r->fifo, out);
    LeaveCriticalSection(&r->cs);

    ReleaseSemaphore(ok ? r->semSpace : r->semItems, 1, NULL);
    return ok;
}

void ring_close(Ring* r)
{
    SetEvent(r->evClosed);       // budi sve koji cekaju; posle toga push i pop vracaju false
}

void ring_destroy(Ring* r, void (*drop)(void* item))
{
    if (r == NULL)
        return;

    // Stavke koje su ostale: drop ih oslobadja (npr. blokove na koje stavka pokazuje).
    if (drop != NULL) {
        char* tmp = (char*)malloc((size_t)r->itemSize);
        if (tmp != NULL) {
            while (fifo_pop_front(r->fifo, tmp))
                drop(tmp);
            free(tmp);
        }
    }
    ring_free_parts(r);
}