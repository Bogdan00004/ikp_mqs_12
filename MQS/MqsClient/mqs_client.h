// mqs_client.h - biblioteka za procese (korak 1.5, prvi deo). Poglavlje 3.5 plana.
//
// Ukljuci ovaj fajl POSLE common.h ili windows.h: windows.h definise makro
// SendMessage (SendMessageA/W) koji bi pokvario ime nase funkcije, pa ga ovde skidamo.
//
// VAZNO: povratni pozivi (MqsMessageCallback, MqsNotifyCallback) izvrsavaju se u niti
// biblioteke koja cita sa veze, zato u njima NE SMEJU da se zovu funkcije ove biblioteke
// koje cekaju odgovor (SendMessage, MqsSubscribe, Resend, GetDeadLetters): zaglavile bi se.
#pragma once
#include "common.h"

#ifdef SendMessage
#undef SendMessage
#endif

typedef void (*MqsMessageCallback)(int queueId, int messageId, const void* data, int size);
typedef void (*MqsNotifyCallback)(int queueId, int messageId, int status);   // N_DELIVERED ili N_FAILED

struct MqsDeadLetter { int messageId; int size; void* data; };

// Pored ResultCode (protocol.h) funkcije mogu da vrate i:
#define MQS_ERR_CONNECTION (-1)
#define MQS_ERR_TIMEOUT    (-2)

bool MqsConnect(const char* host, int port);
void MqsDisconnect();
int  MqsSubscribe(int queueId, MqsMessageCallback cb);                  // ResultCode
void MqsSetNotifyCallback(MqsNotifyCallback cb);
int  SendMessage(int queueId, int messageId, void* message, int messageSize, bool needAck);
int  GetDeadLetters(int queueId, MqsDeadLetter** list, int* count);
void MqsFreeDeadLetters(MqsDeadLetter* list, int count);
int  Resend(int queueId, int messageId);
