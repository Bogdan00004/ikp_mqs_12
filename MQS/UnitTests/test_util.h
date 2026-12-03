// test_util.h - minimalan okvir za testove, bez STL i bez spoljnih biblioteka.
// Svaki test fajl ima funkciju oblika `void test_nesto()` i zove CHECK(uslov).
// main.cpp zove sve testove redom i ispisuje zbir; brojaci su definisani u main.cpp.
#pragma once
#include <stdio.h>

extern int g_checks;
extern int g_failed;

#define CHECK(cond) do { ++g_checks; if (!(cond)) { ++g_failed; \
    printf("  NEUSPEH %s:%d: %s\n", __FILE__, __LINE__, #cond); } } while (0)
