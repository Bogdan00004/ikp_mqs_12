// config.h - argumenti komandne linije servisa
#pragma once
#include "common.h"

// Parsira: <idServisa> <T u ms> <port za procese> <port veze> <adresa drugog servisa ili -> <idRedova...>
// Vraca false i tekst greske u *error; tada out ostaje nepromenjen.
bool        config_parse(int argc, char** argv, ServiceConfig* out, const char** error);
void        config_free(ServiceConfig* cfg);       // oslobadja spisak redova
const char* config_usage();