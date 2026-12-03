// mqs_client.cpp - PRAZNA IMPLEMENTACIJA. Prvi deo je zamenjuje pravom u koraku 1.5.
#include "mqs_client.h"

bool MqsConnect(const char* host, int port) { (void)host; (void)port; return false; }
void MqsDisconnect() {}
int  MqsSubscribe(int queueId, MqsMessageCallback cb) { (void)queueId; (void)cb; return MQS_ERR_CONNECTION; }
void MqsSetNotifyCallback(MqsNotifyCallback cb) { (void)cb; }
int  SendMessage(int queueId, int messageId, void* message, int messageSize, bool needAck)
{ (void)queueId; (void)messageId; (void)message; (void)messageSize; (void)needAck; return MQS_ERR_CONNECTION; }
int  GetDeadLetters(int queueId, MqsDeadLetter** list, int* count)
{ (void)queueId; if (list) *list = NULL; if (count) *count = 0; return MQS_ERR_CONNECTION; }
void MqsFreeDeadLetters(MqsDeadLetter* list, int count) { (void)list; (void)count; }
int  Resend(int queueId, int messageId) { (void)queueId; (void)messageId; return MQS_ERR_CONNECTION; }
