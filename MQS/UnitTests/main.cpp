// UnitTests - pokrece sve testove redom.
#include <stdio.h>
#include "test_util.h"

int g_checks = 0;
int g_failed = 0;

#define RUN(t) do { printf("%s\n", #t); t(); } while (0)

int main()
{
    RUN(test_pool);
    RUN(test_ring);
    RUN(test_hashmap);
    RUN(test_deadline);
    RUN(test_pending);
    RUN(test_dlq);
    RUN(test_local_queues);
    RUN(test_config);
    RUN(test_net);
    RUN(test_client);
    RUN(test_workers);
    RUN(test_tk);
    RUN(test_service);
    RUN(test_td);
    RUN(test_tt);
    RUN(test_td_remote);
    RUN(test_link);
    RUN(test_testapp);
    RUN(test_stress);
    RUN(test_stress2);

    printf("Provera: %d, neuspelo: %d\n", g_checks, g_failed);
    return g_failed == 0 ? 0 : 1;
}