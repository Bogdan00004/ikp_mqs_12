// process.h - pokretanje procesa sa preusmerenim izlazom i ocitavanje njihovog stanja (Windows)
#pragma once
#include "common.h"

struct ChildProcess {
    HANDLE process;
    HANDLE inputWrite;             // kraj cevi kojim se procesu salje Enter; INVALID_HANDLE_VALUE ako je nema
    DWORD  pid;
};

struct ProcessStats {
    long long privateBytes;
    int       threads;
    int       handles;
    long long cpuMs;               // korisnicko i kernel vreme procesa
};

// Pokrece proces; njegov standardni izlaz i greske idu u fajl outputPath. Sa withInput se proces
// pokrece sa cevi kao standardnim ulazom, za servis koji se gasi tasterom Enter.
bool child_start(ChildProcess* child, const char* commandLine, const char* outputPath, bool withInput);

// true ako se proces zavrsio u zadatom roku; exitCode (moze NULL) je njegov izlazni kod.
bool child_wait(const ChildProcess& child, DWORD timeoutMs, DWORD* exitCode);

bool child_send_enter(ChildProcess* child);
void child_kill(ChildProcess* child);
void child_release(ChildProcess* child);                  // zatvara sve ruckice

bool process_stats(const ChildProcess& child, ProcessStats* out);

// Cita fajl u bafer (zavrsava se nulom); false ako fajl ne moze da se otvori.
bool read_text_file(const char* path, char* buf, int cap);