// main.cpp servisa - argumenti, cekanje na kraj i gasenje
#include <stdio.h>
#include <stdlib.h>
#include "config.h"
#include "service.h"
#include "tk.h"

constexpr DWORD CLOSE_WAIT_MS = 4000;       // Windows prekida proces nekoliko sekundi posle zatvaranja prozora

static HANDLE s_stop = NULL;                // trazeno je gasenje: Enter, Ctrl+C ili zatvaranje prozora
static HANDLE s_done = NULL;                // gasenje je zavrseno

static BOOL WINAPI on_console_event(DWORD type)
{
    switch (type) {
    case CTRL_C_EVENT:
    case CTRL_BREAK_EVENT:
        SetEvent(s_stop);
        return TRUE;
    case CTRL_CLOSE_EVENT:
        SetEvent(s_stop);
        WaitForSingleObject(s_done, CLOSE_WAIT_MS);
        return TRUE;
    }
    return FALSE;
}

// Cita se direktno sa ulaza (ne preko stdio), da proces moze da zavrsi i dok ova nit ceka.
// Kraj ulaza (EOF, zatvoren pipe) ne gasi servis.
static DWORD WINAPI wait_for_enter(LPVOID)
{
    HANDLE in = GetStdHandle(STD_INPUT_HANDLE);
    char c = 0;
    DWORD got = 0;
    if (in != NULL && in != INVALID_HANDLE_VALUE && ReadFile(in, &c, 1, &got, NULL) && got > 0)
        SetEvent(s_stop);
    return 0;
}

int main(int argc, char** argv)
{
    const char* error = NULL;
    if (!config_parse(argc, argv, &g_cfg, &error)) {
        fprintf(stderr, "Greska: %s\n\n%s", error, config_usage());
        return 1;
    }

    int poolBlocks = 0;
    if (!config_pool_blocks(getenv("MQS_POOL_BLOCKS"), &poolBlocks)) {
        fprintf(stderr, "Greska: MQS_POOL_BLOCKS mora biti ceo broj od 1 do %d\n", MAX_POOL_BLOCKS);
        config_free(&g_cfg);
        return 1;
    }

    s_stop = CreateEvent(NULL, TRUE, FALSE, NULL);
    s_done = CreateEvent(NULL, TRUE, FALSE, NULL);
    if (s_stop == NULL || s_done == NULL) {
        fprintf(stderr, "Greska: ne mogu da napravim dogadjaje za gasenje\n");
        config_free(&g_cfg);
        return 1;
    }
    SetConsoleCtrlHandler(on_console_event, TRUE);

    int exitCode = 0;
    if (service_start(poolBlocks, &error)) {
        printf("Servis %d slusa procese na portu %d. Enter ili Ctrl+C za kraj.\n", g_cfg.serviceId, tk_local_port());
        HANDLE reader = CreateThread(NULL, 0, wait_for_enter, NULL, 0, NULL);
        if (reader != NULL)
            CloseHandle(reader);
        WaitForSingleObject(s_stop, INFINITE);
        printf("Gasenje servisa...\n");
    }
    else {
        fprintf(stderr, "Greska: %s\n", error);
        exitCode = 1;
    }

    if (!service_stop()) {
        fprintf(stderr, "Greska: niti se nisu zavrsile na vreme\n");
        exitCode = 1;
    }
    SetEvent(s_done);
    config_free(&g_cfg);
    return exitCode;
}