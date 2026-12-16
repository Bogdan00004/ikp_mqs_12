// queues.cpp - lokalni redovi
#include "queues.h"

bool queue_take_for_delivery(int queueId, int* subscriberConnId, int* messageId, MsgBlock** block)
{
    (void)queueId;
    (void)subscriberConnId;
    (void)messageId;
    (void)block;
    return false;
}

void queue_delivery_failed(int queueId, int messageId)
{
    (void)queueId;
    (void)messageId;
}