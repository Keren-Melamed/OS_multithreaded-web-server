#include "segel.h"
#include "request.h"
#include "log.h"
#include "PoolQueue.h"

//
// server.c: A very, very simple web server
//
// To run:
//  ./server <portnum (above 2000)>
//
// Repeatedly handles HTTP requests sent to this port number.
// Most of the work is done within routines written in request.c
//

// Parses command-line arguments
void getargs(int *tcp_port, int *udp_port, int *threadsNum, int *queueSize,
             float* debugSleepTime, int argc, char *argv[])
{
    //Need at least 6 arguments - the exec file name and these 5 pointers.

    if (argc < 6) {
        fprintf(stderr, "Usage: %s <tcp_port> <udp_port> <threadsNum> <queueSize> "
                        "<debugSleepTime>\n", argv[0]);
        exit(1);
    }
    int invalidArgs = 0;
    char *end;
    int tcpInput = strtol(argv[1], &end, 10);
    if (end == argv[1] || *end != '\0') {
        invalidArgs = 1;
    }
    if (tcpInput < 1024 || tcpInput > 65535) {
        invalidArgs = 1;
    }
    int udpInput = strtol(argv[2], &end, 10);
    if (end == argv[2] || *end != '\0') {
        invalidArgs = 1;
    }
    if (udpInput < 1024 || udpInput > 65535) {
        invalidArgs = 1;
    }
    if (tcpInput == udpInput) {
        invalidArgs = 1;
    }
    int threadsNumInput = strtol(argv[3], &end, 10);
    if (end == argv[3] || *end != '\0') {
        invalidArgs = 1;
    }
    if (threadsNumInput <= 0) {
        invalidArgs = 1;
    }
    int queueSizeInput = strtol(argv[4], &end, 10);
    if (end == argv[4] || *end != '\0') {
        invalidArgs = 1;
    }
    if (queueSizeInput <= 0) {
        invalidArgs = 1;
    }
    float sleepTimeInput = strtod(argv[5], &end);
    if (end == argv[5] || *end != '\0') {
        invalidArgs = 1;
    }
    if (sleepTimeInput < 0) {
        sleepTimeInput = 0;
    }
    if (invalidArgs) {
        fprintf(stderr, "Usage: %s <tcp_port> <udp_port> <threadsNum> <queueSize> "
                        "<debugSleepTime>\n", argv[0]);
        exit(1);
    }

    *tcp_port = tcpInput;
    *udp_port = udpInput;
    *threadsNum = threadsNumInput;
    *queueSize = queueSizeInput;
    *debugSleepTime = sleepTimeInput;
}


void* workerRoutine(void* args) {

    struct Thread_Arguments* threadArg = (struct Thread_Arguments*) args;
    while(1) {
        struct timeval taskOutOfQueueTime;
        struct timeval taskArrivalTime;
        int udpFD = threadArg->queue->udpFD;
        pthread_mutex_lock(&threadArg->queue->queueLock);
        while (threadArg->queue->numOfTasks == 0 && threadArg->queue->pingsList[threadArg->id].head == NULL) {
            pthread_cond_wait(&threadArg->queue->listNotEmpty, &threadArg->queue->queueLock);
        }
        //First we take care of a UDP ping task.
        if (threadArg->queue->pingsList[threadArg->id].head != NULL) {
            struct UDP_Node* current = threadArg->queue->pingsList[threadArg->id].head;
            threadArg->queue->pingsList[threadArg->id].head = threadArg->queue->pingsList[threadArg->id].head->next;
            if (threadArg->queue->pingsList[threadArg->id].head == NULL) {
                threadArg->queue->pingsList[threadArg->id].tail = NULL;
            }
            struct sockaddr_in clientAddress =  current->clientAddr;
            char answer[MAXBUF] = {0};
            append_thread_log(answer, &threadArg->queue->statisticsArray[threadArg->id]);
            free(current);
            pthread_mutex_unlock(&threadArg->queue->queueLock);
            UDP_Write(udpFD, &clientAddress, answer, strlen(answer));
            continue;
        } else if (threadArg->queue->numOfTasks > 0) {
        //If we got here, this means no pings, but tcp task
        int connfdToDo = threadArg->queue->connectionsFDList[threadArg->queue->queueHead].connectionFD;
        taskArrivalTime = threadArg->queue->connectionsFDList[threadArg->queue->queueHead].arrivalTime;
        increaseHead(threadArg->queue);
        threadArg->queue->numOfTasks--;
        gettimeofday(&taskOutOfQueueTime, NULL);
        //All requests including errors increment the request counter
        threadArg->queue->statisticsArray[threadArg->id].total_req++;
        pthread_mutex_unlock(&threadArg->queue->queueLock);
        time_stats dum;
        dum.task_arrival = taskArrivalTime;
        dum.task_dispatch = taskOutOfQueueTime;
        // Call the request handler
        requestHandle(connfdToDo, &dum, &threadArg->queue->statisticsArray[threadArg->id], threadArg->log);
        Close(connfdToDo); // Close the connection
        }
    }
    return NULL;
}

int main(int argc, char *argv[])
{
    //Initialize the log
    server_log log;
    log = create_log();

    int tcpFD, udpFD, connfd, tcp_port, udp_port, threadsNum, queueSize, clientlen;
    float debugSleepTime;
    struct sockaddr_in clientaddr;
    struct sockaddr_in udpClientAddr;

    getargs(&tcp_port, &udp_port, &threadsNum, &queueSize, &debugSleepTime, argc, argv);
    setDebugSleepingTime(log, debugSleepTime);
    tcpFD = Open_listenfd(tcp_port);
    udpFD = UDP_Open(udp_port);
    int maxFD;
    if (tcpFD < udpFD) {
        maxFD = udpFD;
    } else {
        maxFD = tcpFD;
    }
    struct Pool_Queue queue;
    PoolQueueInit(&queue, queueSize, threadsNum, udpFD);
    //Create an array of all working threads (not master)
    pthread_t* poolWorkers = malloc(sizeof(pthread_t) * threadsNum);
    if (poolWorkers == NULL) {
        fprintf(stderr, "malloc failed\n");
        exit(1);
    }
    struct Thread_Arguments* threadArguments = malloc(sizeof(struct Thread_Arguments) * threadsNum);
    if (threadArguments == NULL) {
        fprintf(stderr, "malloc failed\n");
        exit(1);
    }
    //workerRoutine will be the thread code
    for (int i = 0; i < threadsNum; i++) {
        //Initialize the statistics for each thread
        queue.statisticsArray[i].id = i + 1;
        queue.statisticsArray[i].stat_req = 0;
        queue.statisticsArray[i].dynm_req = 0;
        queue.statisticsArray[i].post_req = 0;
        queue.statisticsArray[i].total_req = 0;
        ThreadArgumentsInit(&threadArguments[i], &queue, i, log);
        if (pthread_create(&poolWorkers[i], NULL, workerRoutine, (void *) &threadArguments[i]) != 0 ) {
            fprintf(stderr, "pthread_create failed\n");
            exit(1);
        }
    }
    while (1) {
        fd_set readFDs;
        FD_ZERO(&readFDs);
        pthread_mutex_lock(&queue.queueLock);
        int spaceLeft = queue.queueSize - queue.numOfTasks;
        pthread_mutex_unlock(&queue.queueLock);
        //If the list is not empty and we can accept new tcp tasks, listen to the tcp socket
        if (spaceLeft > 0) {
            FD_SET(tcpFD, &readFDs);
        }
        FD_SET(udpFD, &readFDs);
        Select(maxFD + 1, &readFDs, NULL, NULL, NULL);
        if (FD_ISSET(udpFD, &readFDs)) {
            char udpBuffer[MAXLINE] = {0};
            int bytesRead = -1;
            bytesRead = UDP_Read(udpFD, &udpClientAddr, udpBuffer, sizeof(udpBuffer) - 1);
            if (bytesRead == -1) {
                fprintf(stderr, "recvfrom failed\n");
                exit(1);
            }
            if (bytesRead > 0) {
                udpBuffer[bytesRead] = '\0';
                int threadId = atoi(udpBuffer);
                int pingListIndex = threadId - 1;
                //If the thread id is bad, we drop it quietly.
                if (threadId >= 1 && threadId <= threadsNum) {
                    pthread_mutex_lock(&queue.queueLock);
                    addPing(&queue, pingListIndex, &udpClientAddr);
                    //We can't signal a specific thread, so we wake up all of them...
                    pthread_cond_broadcast(&queue.listNotEmpty);
                    pthread_mutex_unlock(&queue.queueLock);
                }
            }
        }
        //tcp request
        if (FD_ISSET(tcpFD, &readFDs)) {
            clientlen = sizeof(clientaddr);
            connfd = Accept(tcpFD, (SA *)&clientaddr, (socklen_t*) &clientlen);
            struct timeval arrival;
            gettimeofday(&arrival, NULL);
            pthread_mutex_lock(&queue.queueLock);
            addConnFD(&queue, connfd, &arrival);
            pthread_mutex_unlock(&queue.queueLock);
            //Signal the workers that there is work to do!
            pthread_cond_signal(&queue.listNotEmpty);
        }
    }
    // Clean up the server log before exiting
    for (int i = 0; i < threadsNum; i++) {
        pthread_join(poolWorkers[i], NULL);
    }
    PoolQueueDestroy(&queue);
    free(poolWorkers);
    free(threadArguments);
    destroy_log(log);
}
