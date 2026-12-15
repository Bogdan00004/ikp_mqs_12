// main.cpp servisa - za sada samo definise globalne promenljive iz common.h.
// Svaki modul sa nitima ima isti oblik (start, wake, handles, destroy), pa main
// sve pokrece i gasi na isti nacin.
#include <stdio.h>
#include "common.h"

ServiceConfig  g_cfg = {};
volatile LONG  g_shutdown = 0;
Ring *g_rq = NULL, *g_po = NULL, *g_jobs = NULL;

int main(int argc, char** argv)
{
    (void)argc; (void)argv;
    printf("MQS kostur: servis jos nije implementiran.\n");
    return 0;
}
