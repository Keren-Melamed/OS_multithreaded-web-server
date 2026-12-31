#ifndef __REQUEST_H__
#define __REQUEST_H__

#include "log.h"
#include "Statistics.h"


// Handles a client request.
// - fd: the connection socket
// - arrival: time the request arrived
// - dispatch: time the thread began processing the request
// - t_stats: pointer to the current thread's statistics (must be updated by student)
// - log: server-wide shared log (thread-safe access required)

// Statistics helpers (provided): build the job/thread statistics blocks.
int append_job_log(char* buf, time_stats tm_stats);
int append_thread_log(char* buf, threads_stats t_stats);
int append_stats(char* buf, threads_stats t_stats, time_stats tm_stats);

void requestHandle(int fd, time_stats* tm_stats,  threads_stats t_stats, server_log log);
#endif
