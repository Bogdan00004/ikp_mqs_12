// mqs_client.h - biblioteka za procese.
//
// Ukljucuje se posle common.h ili windows.h: windows.h definise makro SendMessage
// (SendMessageA/W) koji bi promenio ime ove funkcije, pa se ovde skida.
//
// Povratni pozivi (MqsMessageCallback, MqsNotifyCallback) izvrsavaju se u niti
// biblioteke koja cita sa veze, zato u njima ne smeju da se zovu funkcije koje cekaju
// odgovor (SendMessage, MqsSubscribe, Resend, GetDeadLetters, MqsDisconnect): zaglavile
// bi se. Servis dobija potvrdu prijema tek kad se MqsMessageCallback vrati.
//
// SendMessage, MqsSubscribe, GetDeadLetters i Resend mogu da se zovu iz vise niti, ali
// se izvrsavaju jedan po jedan. MqsConnect i MqsDisconnect se ne zovu istovremeno sa
// ostalim funkcijama.
#pragma once
#include "common.h"

#ifdef SendMessage
#undef SendMessage
#endif

typedef void (*MqsMessageCallback)(int queueId, int messageId, const void* data, int size);
typedef void (*MqsNotifyCallback)(int queueId, int messageId, int status);   // N_DELIVERED ili N_FAILED

struct MqsDeadLetter { int messageId; int size; void* data; };

// Pored ResultCode (protocol.h) funkcije mogu da vrate i:
constexpr int MQS_ERR_CONNECTION = -1;   // nema veze sa servisom ili se prekinula tokom poziva
constexpr int MQS_ERR_TIMEOUT = -2;   // servis nije odgovorio na vreme
constexpr int MQS_ERR_ARGUMENT = -3;   // neispravan argument (NULL ili negativna velicina)

bool MqsConnect(const char* host, int port);
void MqsDisconnect();
int  MqsSubscribe(int queueId, MqsMessageCallback cb);                  // ResultCode
void MqsSetNotifyCallback(MqsNotifyCallback cb);
int  SendMessage(int queueId, int messageId, void* message, int messageSize, bool needAck);
int  GetDeadLetters(int queueId, MqsDeadLetter** list, int* count);     // lista se vraca preko MqsFreeDeadLetters
void MqsFreeDeadLetters(MqsDeadLetter* list, int count);
int  Resend(int queueId, int messageId);

// Koliko dugo funkcije cekaju odgovor servisa (podrazumevano 10.000 ms).
void MqsSetRequestTimeout(int ms);