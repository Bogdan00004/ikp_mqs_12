// test_util.h - minimalan okvir za testove, bez STL-a i spoljnih biblioteka.
// Test je funkcija oblika void test_nesto() koja poziva CHECK(uslov); main.cpp
// ih zove redom i ispisuje zbir. Brojaci su definisani u main.cpp.
#pragma once
#include <stdio.h>

extern int g_checks;
extern int g_failed;

#define CHECK(cond) do { ++g_checks; if (!(cond)) { ++g_failed; \
    printf("  NEUSPEH %s:%d: %s\n", __FILE__, __LINE__, #cond); } } while (0)

// Spisak testova (po jedan po fajlu).
void test_pool();
void test_ring();
void test_hashmap();
void test_deadline();
void test_pending();
void test_dlq();
void test_local_queues();
void test_config();
void test_tk();
void test_net();
void test_client();
void test_workers();
void test_service();
void test_td();
void test_tt();
void test_td_remote();
void test_link();
void test_testapp();
void test_stress();
void test_stress2();