# Multi-Threaded TCP/UDP Web Server

A concurrent HTTP web server written in C featuring a fixed-size producer-consumer thread pool, writer-priority reader-writer logging, and real-time UDP telemetry. Built as part of the **Operating Systems (`02340123`)** course at the Technion – Israel Institute of Technology.

## Features & Architecture

- **Fixed-Size Thread Pool (Producer-Consumer):**
  - A **master thread** accepts incoming TCP client connections and enqueues them into a bounded FIFO queue.
  - A fixed pool of **worker threads** dequeues and processes requests concurrently using `pthread` mutexes and condition variables (zero busy-waiting).
- **Writer-Priority Reader-Writer Log (`log.c`):**
  - `GET` requests act as **writers**, appending request records to the shared server log with exclusive access and writer priority to prevent starvation.
  - `POST` requests act as **readers**, allowing concurrent reads of the full log contents.
- **Multi-Port Telemetry & UDP Pings:**
  - Collects per-request timing metrics (`Stat-Req-Arrival`, `Stat-Req-Dispatch`, `Stat-Log-Arrival`, `Stat-Log-Dispatch`) returned in HTTP response headers.
  - Tracks per-thread counters (`Stat-Thread-Id`, `Count`, `Static`, `Dynamic`, `Post`) served over a dedicated **UDP port** with priority over queued TCP jobs.
- **Debug Sleep Mode:** Optional sleep duration inside the log critical section to simulate slow disk I/O and test synchronization behavior under contention.

## Build & Run

```bash
make
./server [tcp_portnum] [udp_portnum] [threads] [queue_size] [debug_sleep_time]
```

**Example:**
```bash
./server 5003 5004 8 16 0
```

Send requests with the included client:
```bash
./client localhost 5003 home.html GET
./client localhost 5003 home.html POST
```

## Environment
- **Language:** C (`pthreads`, POSIX sockets)
- **OS:** Linux (Ubuntu)

## Academic Note
Implemented as part of the *Operating Systems* (`02340123`) coursework at the Technion – Israel Institute of Technology.
~~~~[cite: 13, 14, 15, 16, 17, 18, 19, 20, 21]
