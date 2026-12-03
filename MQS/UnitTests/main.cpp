// UnitTests - pokrece sve testove redom. Kad dodas test fajl, ovde dodaj
// deklaraciju funkcije i poziv (npr. void test_pool(); ... test_pool();).
#include <stdio.h>
#include "test_util.h"

int g_checks = 0;
int g_failed = 0;

int main()
{
    // Ovde idu pozivi testova, npr. test_pool(); test_ring(); ...

    printf("Provera: %d, neuspelo: %d\n", g_checks, g_failed);
    return g_failed == 0 ? 0 : 1;
}
