#include "log.h"
#include "request.h"
#include "segel.h"
#include "Statistics.h"


struct Readers_Writers_Lock {
    int readersInside;
    int writersInside;
    int writersWaiting;
    pthread_cond_t read_allowed;
    pthread_cond_t write_allowed;
    pthread_mutex_t global_lock;
};

// Opaque struct definition
struct Server_Log {
    rw_lock log_lock;
    log_entry* head;
    log_entry* tail;
    int numOfEntries;
    int totalLogLength;
    float sleepTime;
};


struct Log_Entry {
    char* data;
    log_entry* next_entry;
};



void readers_writers_init(rw_lock* lock) {
    lock->readersInside = 0;
    lock->writersInside = 0;
    lock->writersWaiting = 0;
    pthread_cond_init(&lock->read_allowed, NULL);
    pthread_cond_init(&lock->write_allowed, NULL);
    pthread_mutex_init(&lock->global_lock, NULL);
}

void readers_writers_destroy(rw_lock* lock) {
    pthread_cond_destroy(&lock->read_allowed);
    pthread_cond_destroy(&lock->write_allowed);
    pthread_mutex_destroy(&lock->global_lock);
}

void reader_lock(rw_lock* lock) {
    pthread_mutex_lock(&lock->global_lock);
    while (lock->writersInside > 0 || lock->writersWaiting > 0) {
        pthread_cond_wait(&lock->read_allowed, &lock->global_lock);
    }
    lock->readersInside++;
    pthread_mutex_unlock(&lock->global_lock);
}

void reader_unlock(rw_lock* lock) {
    pthread_mutex_lock(&lock->global_lock);
    lock->readersInside--;
    if (lock->readersInside == 0) {
        pthread_cond_signal(&lock->write_allowed);
    }
    pthread_mutex_unlock(&lock->global_lock);
}

void writer_lock(rw_lock* lock) {
    pthread_mutex_lock(&lock->global_lock);
    lock->writersWaiting++;
    while (lock->writersInside + lock->readersInside > 0) {
        pthread_cond_wait(&lock->write_allowed, &lock->global_lock);
    }
    lock->writersWaiting--;
    lock->writersInside++;
    pthread_mutex_unlock(&lock->global_lock);
}

void writer_unlock(rw_lock* lock) {
    pthread_mutex_lock(&lock->global_lock);
    lock->writersInside--;
    if (lock->writersInside == 0) {
        pthread_cond_broadcast(&lock->read_allowed);
        pthread_cond_signal(&lock->write_allowed);
    }
    pthread_mutex_unlock(&lock->global_lock);
}


// Creates a new server log instance (stub)
server_log create_log() {
    server_log log = malloc(sizeof(struct Server_Log));
    if (log == NULL) {
        fprintf(stderr, "malloc failed\n");
        exit(1);
    }
    log->head = NULL;
    log->tail = NULL;
    log->numOfEntries = 0;
    log->totalLogLength = 0;
    readers_writers_init(&log->log_lock);
    return log;
}

void setDebugSleepingTime(server_log log, float time) {
    log->sleepTime = time;
}
// Destroys and frees the log (stub)
void destroy_log(server_log log) {
    log_entry* current = log->head;
    while (current) {
        log_entry* toDelete = current;
        current = current->next_entry;
        free(toDelete->data);
        free(toDelete);
    }
    readers_writers_destroy(&log->log_lock);
    free(log);
}

//reader writer lock
// Returns dummy log content as string (stub)
int get_log(server_log log, char** dst, time_stats* timeStats) {
    // This function should handle concurrent access
    struct timeval logArrivalTime;
    gettimeofday(&logArrivalTime, NULL);
    struct timeval logDispatchTime;
    timeStats->log_enter = logArrivalTime;
    reader_lock(&log->log_lock);
    usleep((useconds_t)(log->sleepTime * 1000000.0));
    gettimeofday(&logDispatchTime, NULL);
    timeStats->log_exit = logDispatchTime;
    int length = log->totalLogLength;
    //Add number of #
    if (log->numOfEntries > 0) {
        length += log->numOfEntries - 1;
    }
    //+1 for the null terminator '\0'
    char outputBuffer[length + 1];
    outputBuffer[0] = '\0';
    createLogOutput(log, outputBuffer);
    //+1 for the null terminator '\0'
    *dst = (char*)malloc(length + 1); // Allocate for caller
    if (*dst != NULL) {
        strcpy(*dst, outputBuffer);
    } else {
        fprintf(stderr, "malloc failed\n");
        reader_unlock(&log->log_lock);
        exit(1);
    }
    reader_unlock(&log->log_lock);
    return length;
}

void createLogOutput(server_log log, char* buffer) {
    //No entries! Log is empty, we return and do nothing
    if (log->head == NULL) {
        return;
    }
    //Else there are some entries;
    strcpy(buffer, log->head->data);
    log_entry* current = log->head->next_entry;
    while (current != NULL) {
        //add a # between each entry
        strcat(buffer, "#");
        //add the next entry;
        strcat(buffer, current->data);
        current = current->next_entry;
    }
}
//reader writer lock
// Appends a new entry to the log (no-op stub)
void add_to_log(server_log log, char* buffer, threads_stats threadsStats, time_stats* timeStats) {
    struct timeval logArrivalTime;
    gettimeofday(&logArrivalTime, NULL);
    struct timeval logDispatchTime;
    timeStats->log_enter = logArrivalTime;
    writer_lock(&log->log_lock);
    //Put the log to sleep
    usleep((useconds_t)(log->sleepTime * 1000000.0));
    gettimeofday(&logDispatchTime, NULL);
    timeStats->log_exit = logDispatchTime;
    //append_stats returns the length of the statistics message
    int length = append_stats(buffer, threadsStats, *timeStats);
    log_entry* newEntry = malloc(sizeof(struct Log_Entry));
    if (newEntry == NULL) {
        fprintf(stderr, "malloc failed\n");
        exit(1);
    }
    newEntry->data = malloc(strlen(buffer) + 1);
    if (newEntry->data == NULL) {
        fprintf(stderr, "malloc failed\n");
        exit(1);
    }
    strcpy(newEntry->data, buffer);
    newEntry->next_entry = NULL;
    if(log->head == NULL) {
        log->head = newEntry;
        log->tail = newEntry;
    } else {
        log->tail->next_entry = newEntry;
        log->tail = newEntry;
    }
    log->numOfEntries++;
    log->totalLogLength += length;
    writer_unlock(&log->log_lock);
    // This function should handle concurrent access
}
