//
// Created by omers on 7/1/2026.
#include "PoolQueue.h"


void increaseTail(struct Pool_Queue* queue) {
    queue->queueTail = (queue->queueTail + 1) % queue->queueSize;
}

void increaseHead(struct Pool_Queue* queue) {
    queue->queueHead = (queue->queueHead + 1) % queue->queueSize;
}

void addConnFD(struct Pool_Queue* queue, int connfd, struct timeval* aTime) {
    if (queue->numOfTasks == queue->queueSize) {
        return;
    }
    queue->connectionsFDList[queue->queueTail].connectionFD = connfd;
    queue->connectionsFDList[queue->queueTail].arrivalTime = *aTime;
    queue->numOfTasks++;
    increaseTail(queue);
}


void PoolQueueInit(struct Pool_Queue* queue, int queueSize, int threadsNum, int udpFD) {
    queue->connectionsFDList = malloc(sizeof(struct Queue_Element) * queueSize);
    if (queue->connectionsFDList == NULL) {
        fprintf(stderr, "malloc failed\n");
        exit(1);
    }
    queue->queueSize = queueSize;
    queue->queueHead = 0;
    queue->queueTail = 0;
    queue->numOfTasks = 0;
    queue->numOfThreads = threadsNum;
    pthread_cond_init(&queue->listNotEmpty, NULL);
    //pthread_cond_init(&queue->canReceiveMore, NULL);
    pthread_mutex_init(&queue->queueLock, NULL);
    queue->statisticsArray = malloc(sizeof(struct Threads_stats) * threadsNum);
    if (queue->statisticsArray == NULL) {
        fprintf(stderr, "malloc failed\n");
        exit(1);
    }
    queue->pingsList = malloc(sizeof(struct UDP_Queue) * threadsNum);
    if (queue->pingsList == NULL) {
        fprintf(stderr, "malloc failed\n");
        exit(1);
    }
    for (int i = 0; i < threadsNum; i++) {
        queue->pingsList[i].head = NULL;
        queue->pingsList[i].tail = NULL;
    }
    queue->udpFD = udpFD;
}

void PoolQueueDestroy(struct Pool_Queue* queue) {
    for (int i = 0; i < queue->numOfThreads; i++) {
        UDPQueueDelete(&queue->pingsList[i]);
    }
    free(queue->pingsList);
    free(queue->statisticsArray);
    free(queue->connectionsFDList);
    pthread_cond_destroy(&queue->listNotEmpty);
    pthread_mutex_destroy(&queue->queueLock);
}


void ThreadArgumentsInit(struct Thread_Arguments* args, struct Pool_Queue* queue, int aId, server_log serverLog) {
    args->queue = queue;
    args->id = aId;
    args->log = serverLog;
}

void QueueElementInit(struct Queue_Element* element, int connFD, struct timeval* aTime) {
    element->connectionFD = connFD;
    element->arrivalTime = *aTime;
}

void addPing(struct Pool_Queue* queue, int id, struct sockaddr_in *addr) {
    struct UDP_Node* newNode = malloc(sizeof(struct UDP_Node));
    if (newNode == NULL) {
        fprintf(stderr, "malloc failed\n");
        exit(1);
    }
    newNode->clientAddr = *addr;
    newNode->next = NULL;
    if(queue->pingsList[id].head == NULL) {
        queue->pingsList[id].head = newNode;
        queue->pingsList[id].tail = newNode;
    } else {
        queue->pingsList[id].tail->next = newNode;
        queue->pingsList[id].tail = newNode;
    }
}

void UDPQueueDelete(struct UDP_Queue* list) {
    struct UDP_Node* current = list->head;
    while (current != NULL) {
        struct UDP_Node* toDelete = current;
        current = current->next;
        free(toDelete);
    }
    list->head = NULL;
    list->tail = NULL;
}


//
