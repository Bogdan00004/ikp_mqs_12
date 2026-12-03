// queues.h - lokalni redovi (korak 2.3, drugi deo). Poglavlje 3.4 plana.
// Ovde je samo deo koji koristi prvi deo (radnici); drugi deo dodaje ostalo
// (queue_find, queue_enqueue, queue_subscribe, queue_confirm...).
#pragma once
#include "mqs_types.h"

// Pod kriticnom sekcijom reda: ako red ima pretplatnika, nema isporuke u toku i nije prazan,
// skida poruku sa pocetka, postavlja "isporuka u toku" i vraca true (blok ima novu referencu).
bool queue_take_for_delivery(int queueId, int* subscriberConnId, int* messageId, MsgBlock** block);
// Vraca poruku na pocetak reda i skida oznaku "isporuka u toku".
void queue_delivery_failed(int queueId, int messageId);
