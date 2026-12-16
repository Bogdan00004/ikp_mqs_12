// config.h - argumenti komandne linije servisa
#pragma once
#include "common.h"

// Parsira: <idServisa> <T u ms> <port za procese> <port veze> <adresa drugog servisa ili -> <idRedova...>
// Vraca false i tekst greske u *error; tada out ostaje nepromenjen.
bool        config_parse(int argc, char** argv, ServiceConfig* out, const char** error);
void        config_free(ServiceConfig* cfg);       // oslobadja spisak redova
const char* config_usage();

// Najveci dozvoljen broj blokova u poolu (promenljiva okruzenja MQS_POOL_BLOCKS).
constexpr int MAX_POOL_BLOCKS = 262144;

// Broj blokova iz teksta promenljive okruzenja. NULL ili prazan tekst znaci POOL_BLOCKS.
// Vraca false za sve sto nije ceo broj od 1 do MAX_POOL_BLOCKS; out tada ostaje nepromenjen.
bool        config_pool_blocks(const char* text, int* out);