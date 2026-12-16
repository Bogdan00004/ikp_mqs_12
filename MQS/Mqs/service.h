// service.h - pokretanje i gasenje svih modula servisa
#pragma once
#include "common.h"

// Pokrece redom: mrezu, pool, redove, tabelu klijenata, radnike, TD, TT, vezu, a TK na kraju,
// da zahtev ne stigne pre nego sto je sve spremno. Ako nesto ne uspe, sve sto je vec pokrenuto
// se gasi, a *error dobija opis razloga. Konfiguracija se cita iz g_cfg.
bool service_start(int poolBlocks, const char** error);

// Uredno gasenje. Bezbedno je zvati i kad servis nije pokrenut. Vraca false ako se neka nit nije
// zavrsila na vreme; tada se strukture ne oslobadjaju, jer ih nit jos koristi.
bool service_stop();