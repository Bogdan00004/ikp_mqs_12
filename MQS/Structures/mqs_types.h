// mqs_types.h - tipovi koje dele oba dela (poglavlje 3.2 plana).
#pragma once
#include "common.h"

struct MsgBlock {                   // blok iz buffer pool-a
    volatile LONG refs;             // broj drzalaca; kad padne na 0 vraca se u pool
    int           size;             // broj korisnih bajtova u data
    char          data[MAX_MESSAGE_SIZE];
};

enum ReqType { REQ_SUBSCRIBE, REQ_SEND, REQ_GET_DEAD, REQ_RESEND, REQ_CONFIRM, REQ_CLIENT_GONE };
struct Request {                    // TK -> RQ -> TD
    int       type;                 // ReqType
    int       connId;               // proces koji je poslao zahtev
    int       queueId;
    int       messageId;            // SEND, RESEND, CONFIRM
    bool      needAck;              // SEND
    MsgBlock* block;                // SEND: sadrzaj; jedna referenca prelazi na TD
};

enum OutType { OUT_MSG, OUT_ACK };
struct OutFrame {                   // TD, TT, TV -> PO -> TS
    int       type;                 // OutType
    int       queueId;
    int       messageId;
    int       senderServiceId;      // MSG
    int       senderConnId;         // MSG i ACK: ID veze posiljaoca na polaznom servisu
    bool      needAck;              // MSG
    int       sendNo;               // MSG: koje je ovo slanje (1 do 4)
    MsgBlock* block;                // MSG: sadrzaj; jedna referenca prelazi na TS
};

struct InMsg {                      // MSG koji je TV procitao sa veze
    int queueId, messageId, senderServiceId, senderConnId;
    bool      needAck;
    MsgBlock* block;                // NULL kad nema slobodnog bloka (okvir je ipak procitan)
};

enum JobKind { JOB_RESULT, JOB_NOTIFY, JOB_DELIVER, JOB_DEAD };
struct DeadItem { int messageId; MsgBlock* block; };
struct DeadSnapshot { int count; DeadItem* items; };   // pravi TD, oslobadja radnik
struct Job {                        // TK, TV, TD, TT -> red poslova -> radnici
    int           kind;             // JobKind
    int           connId;           // kome se salje (RESULT, NOTIFY, DEAD)
    int           queueId;
    int           messageId;
    int           code;             // ResultCode (RESULT) ili NotifyStatus (NOTIFY)
    int           reqType;          // RESULT: na koji je zahtev odgovor
    DeadSnapshot* dead;             // DEAD
};
