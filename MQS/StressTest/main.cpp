// StressTest - stress testovi servisa; prvi argument bira test
#include <stdio.h>
#include <string.h>
#include "stress1.h"

int main(int argc, char** argv)
{
    if (argc >= 2 && strcmp(argv[1], "stress1") == 0)
        return stress1_run(argc - 1, argv + 1);

    fprintf(stderr, "Upotreba: StressTest stress1 [opcije]\n");
    return 1;
}