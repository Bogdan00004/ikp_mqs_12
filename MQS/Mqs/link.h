// link.h - veza izmedju dva servisa, niti TS i TV.
// Servis 1 slusa na portu veze, a servis 2 se povezuje na njega i ponavlja pokusaj dok ne uspe.
// TV uspostavlja i obnavlja vezu i jedini cita sa nje; TS prazni PO i jedini pise na nju
// (osim okvira HELLO, koji TV salje pre nego sto veza postane dostupna TS-u).
#pragma once
#include "common.h"

// Pokrece TS i TV; servis 1 pre toga otvara port veze. Vraca false ako je port zauzet ili
// nit nije pokrenuta. Zove je servis posle Pending-a, redova i PO.
bool link_start();

// Prekida citanje i slanje koji su u toku na vezi. Zove je servis pri gasenju, posto
// postavi g_shutdown.
void link_wake();

// Upisuje handle-ove niti u out, najvise max. Vraca broj upisanih.
int  link_handles(HANDLE* out, int max);

// Zatvara sokete i handle-ove. Zove se posle cekanja na niti.
void link_destroy();

// Da li je veza uspostavljena i HELLO razmenjen. Zove TD.
bool link_is_up();

// Port na kom servis 1 ceka drugi servis, -1 kad ne slusa (za testove).
int  link_local_port();
