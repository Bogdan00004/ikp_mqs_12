// deadline_list.cpp - dvostruka lista rokova
//
// Lista nema svoje cvorove: DNode stoji u elementu, a lista samo prevezuje
// pokazivace. Zato su sve operacije O(1) i nijedna ne zauzima memoriju.
#include "deadline_list.h"
#include <stddef.h>

void dl_init(DList* list)
{
    list->head = NULL;
    list->tail = NULL;
    list->count = 0;
}

void dl_node_init(DNode* node)
{
    node->prev = NULL;
    node->next = NULL;
    node->deadline = 0;
    node->linked = false;
}

bool dl_push_back(DList* list, DNode* node)
{
    if (list == NULL || node == NULL || node->linked)
        return false;

    node->prev = list->tail;
    node->next = NULL;
    if (list->tail != NULL)
        list->tail->next = node;
    else
        list->head = node;
    list->tail = node;
    node->linked = true;
    ++list->count;
    return true;
}

// Susedi se povezu medjusobno, a cvor ostaje sa prev = next = NULL,
// pa drugi poziv za isti cvor ne dira listu.
bool dl_remove(DList* list, DNode* node)
{
    if (list == NULL || node == NULL || !node->linked)
        return false;

    if (node->prev != NULL)
        node->prev->next = node->next;
    else
        list->head = node->next;

    if (node->next != NULL)
        node->next->prev = node->prev;
    else
        list->tail = node->prev;

    node->prev = NULL;
    node->next = NULL;
    node->linked = false;
    --list->count;
    return true;
}

DNode* dl_first(const DList* list)
{
    return list != NULL ? list->head : NULL;
}

int dl_count(const DList* list)
{
    return list != NULL ? list->count : 0;
}
