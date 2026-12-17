// test_deadline.cpp - testovi za dvostruku listu rokova
#include <stdlib.h>
#include "common.h"
#include "deadline_list.h"
#include "test_util.h"

constexpr int N = 10000;

static DNode g_nodes[N];               // cvorovi su u nizu, kao sto su u PendingMsg

// Prolazi listu u oba smera i proverava da prev i next odgovaraju jedan drugom,
// da je broj cvorova tacan i da rokovi ne opadaju.
static bool list_consistent(const DList* l)
{
    int n = 0;
    const DNode* prev = NULL;
    for (const DNode* p = l->head; p != NULL; p = p->next) {
        if (p->prev != prev || !p->linked)
            return false;
        if (prev != NULL && prev->deadline > p->deadline)
            return false;
        prev = p;
        if (++n > N)
            return false;               // petlja u listi
    }
    if (prev != l->tail || n != l->count)
        return false;

    n = 0;
    const DNode* next = NULL;
    for (const DNode* p = l->tail; p != NULL; p = p->prev) {
        if (p->next != next)
            return false;
        next = p;
        if (++n > N)
            return false;
    }
    return next == l->head && n == l->count;
}

static void fill(DList* l, int n)
{
    dl_init(l);
    for (int i = 0; i < n; ++i) {
        dl_node_init(&g_nodes[i]);
        g_nodes[i].deadline = 1000 + (ULONGLONG)(i / 3);     // vise cvorova sa istim rokom
        dl_push_back(l, &g_nodes[i]);
    }
}

//  prazna lista i jedan cvor

static void test_dl_empty()
{
    DList l;
    dl_init(&l);
    CHECK(dl_first(&l) == NULL);
    CHECK(dl_count(&l) == 0);
    CHECK(list_consistent(&l));

    DNode a;
    dl_node_init(&a);
    CHECK(!a.linked);
    CHECK(!dl_remove(&l, &a));          // nepovezan cvor ne rusi program
    CHECK(dl_count(&l) == 0);

    CHECK(dl_push_back(&l, &a));
    CHECK(a.linked);
    CHECK(dl_first(&l) == &a);
    CHECK(l.tail == &a);
    CHECK(dl_count(&l) == 1);
    CHECK(!dl_push_back(&l, &a));       // isti cvor dva puta ne moze
    CHECK(dl_count(&l) == 1);

    CHECK(dl_remove(&l, &a));
    CHECK(!a.linked);
    CHECK(a.prev == NULL && a.next == NULL);
    CHECK(dl_first(&l) == NULL);
    CHECK(l.tail == NULL);
    CHECK(dl_count(&l) == 0);
    CHECK(!dl_remove(&l, &a));          // dvostruko uklanjanje

    CHECK(dl_push_back(&l, &a));        // posle uklanjanja moze ponovo
    CHECK(dl_count(&l) == 1);
    CHECK(dl_remove(&l, &a));

    CHECK(!dl_push_back(NULL, &a));
    CHECK(!dl_push_back(&l, NULL));
    CHECK(!dl_remove(&l, NULL));
    CHECK(dl_first(NULL) == NULL);
    CHECK(dl_count(NULL) == 0);
}

//  10.000 cvorova: prvi, poslednji i iz sredine

static void test_dl_many()
{
    DList l;
    fill(&l, N);
    CHECK(dl_count(&l) == N);
    CHECK(dl_first(&l) == &g_nodes[0]);
    CHECK(l.tail == &g_nodes[N - 1]);
    CHECK(list_consistent(&l));

    CHECK(dl_remove(&l, &g_nodes[0]));                  // prvi
    CHECK(dl_first(&l) == &g_nodes[1]);
    CHECK(g_nodes[1].prev == NULL);
    CHECK(dl_remove(&l, &g_nodes[N - 1]));              // poslednji
    CHECK(l.tail == &g_nodes[N - 2]);
    CHECK(g_nodes[N - 2].next == NULL);
    CHECK(dl_count(&l) == N - 2);
    CHECK(list_consistent(&l));

    CHECK(dl_remove(&l, &g_nodes[N / 2]));              // iz sredine
    CHECK(g_nodes[N / 2 - 1].next == &g_nodes[N / 2 + 1]);
    CHECK(g_nodes[N / 2 + 1].prev == &g_nodes[N / 2 - 1]);
    CHECK(dl_count(&l) == N - 3);

    int removed = 3;
    for (int i = 2; i < N - 2; i += 7) {                // jos mnogo iz sredine
        if (i == N / 2)
            continue;
        CHECK(dl_remove(&l, &g_nodes[i]));
        ++removed;
    }
    CHECK(dl_count(&l) == N - removed);
    CHECK(list_consistent(&l));

    CHECK(!dl_remove(&l, &g_nodes[0]));                 // vec uklonjen
    CHECK(!dl_remove(&l, &g_nodes[N / 2]));
    CHECK(dl_count(&l) == N - removed);
    CHECK(list_consistent(&l));

    // Skidanje uvek prvog, kao sto ce raditi TT: rokovi izlaze po redu.
    ULONGLONG last = 0;
    int n = 0;
    bool ordered = true;
    for (DNode* f = dl_first(&l); f != NULL; f = dl_first(&l)) {
        if (f->deadline < last)
            ordered = false;
        last = f->deadline;
        dl_remove(&l, f);
        ++n;
    }
    CHECK(ordered);
    CHECK(n == N - removed);
    CHECK(dl_count(&l) == 0);
    CHECK(dl_first(&l) == NULL && l.tail == NULL);
}

//  ponovno postavljanje roka: skini pa vrati na kraj (kao pending_arm)

static void test_dl_rearm()
{
    DList l;
    fill(&l, 100);
    ULONGLONG now = 5000;
    for (int i = 0; i < 100; i += 2) {
        CHECK(dl_remove(&l, &g_nodes[i]));
        g_nodes[i].deadline = now++;
        CHECK(dl_push_back(&l, &g_nodes[i]));
    }
    CHECK(dl_count(&l) == 100);
    CHECK(list_consistent(&l));                         // rokovi i dalje ne opadaju
    CHECK(dl_first(&l) == &g_nodes[1]);
    CHECK(l.tail == &g_nodes[98]);

    // Mesanje: nasumicno skidanje i vracanje na kraj sa novim rokom.
    srand(12345);
    for (int k = 0; k < 10000; ++k) {
        int i = rand() % 100;
        if (g_nodes[i].linked) {
            dl_remove(&l, &g_nodes[i]);
        } else {
            g_nodes[i].deadline = now++;
            dl_push_back(&l, &g_nodes[i]);
        }
    }
    int linked = 0;
    for (int i = 0; i < 100; ++i)
        if (g_nodes[i].linked)
            ++linked;
    CHECK(dl_count(&l) == linked);
    CHECK(list_consistent(&l));
}

void test_deadline()
{
    test_dl_empty();
    test_dl_many();
    test_dl_rearm();
}
