#ifndef SERVER_LOG_H
#define SERVER_LOG_H

#include "Statistics.h"


typedef struct Readers_Writers_Lock rw_lock;

typedef struct Server_Log* server_log;

typedef struct Log_Entry log_entry;


void readers_writers_init(rw_lock* lock);
void readers_writers_destroy(rw_lock* lock);
void reader_lock(rw_lock* lock);
void reader_unlock(rw_lock* lock);
void writer_lock(rw_lock* lock);
void writer_unlock(rw_lock* lock);



// Creates a new server log instance
server_log create_log();

void setDebugSleepingTime(server_log log, float time);

//Helper function to create the huge string for POST request
void createLogOutput(server_log log, char* buffer);

// Destroys and frees the log
void destroy_log(server_log log);

// Returns the log contents as a string (null-terminated)
// NOTE: caller is responsible for freeing dst
int get_log(server_log log, char** dst, time_stats* timeStats;);

// Appends a new entry to the log
//(server_log log, const char* data, int data_len)///// original arguments from the Segel
void add_to_log(server_log log, char* buffer, threads_stats threadsStats, time_stats* timeStats);

#endif // SERVER_LOG_H
