//
// Created by omers on 7/1/2026.
//

#ifndef SERVER_FILES_POOLQUEUE_H
#define SERVER_FILES_POOLQUEUE_H
#include "segel.h"
#include "log.h"

typedef struct UDP_Node {
    struct sockaddr_in clientAddr;
    struct UDP_Node* next;
} UDP_Node;

typedef struct UDP_Queue {
    UDP_Node* head;
    UDP_Node* tail;
} UDP_Queue;

typedef struct Pool_Queue {
    struct Queue_Element* connectionsFDList;
    struct UDP_Queue* pingsList;
    int queueSize;
    int queueHead;
    int queueTail;
    int numOfTasks;
    pthread_mutex_t queueLock;
    pthread_cond_t listNotEmpty;
    struct Threads_stats* statisticsArray;
    int udpFD;
    int numOfThreads;
} Pool_Queue;

typedef struct Thread_Arguments {
    struct Pool_Queue* queue;
    int id;
    server_log log;
} Thread_Arguments;

typedef struct Queue_Element {
    int connectionFD;
    struct timeval arrivalTime;
} Queue_Element;



void increaseTail(struct Pool_Queue* queue);
void increaseHead(struct Pool_Queue* queue);
void addConnFD(struct Pool_Queue* queue, int connfd, struct timeval* aTime);
void PoolQueueInit(struct Pool_Queue* queue, int queueSize, int threadsNum, int udpFD);
void ThreadArgumentsInit(struct Thread_Arguments* args, struct Pool_Queue* queue, int aId, server_log serverLog);
void QueueElementInit(struct Queue_Element* element, int connFD, struct timeval* aTime);
void addPing(struct Pool_Queue* queue, int id, struct sockaddr_in *addr);
void PoolQueueDestroy(struct Pool_Queue* queue);
void UDPQueueDelete(struct UDP_Queue* list);



#endif //SERVER_FILES_POOLQUEUE_H
