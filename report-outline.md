# Team 5 Job Runner — Term Project Report

Validated code baseline: `3b6b9524521f942a14a3fd8e0cfc410c4b43b56f`

## 1. Design in one diagram

```text
Machine A (server host)                              Machine B (worker host)
+-------------+  TCP  +-------------------------+  TCP  +----------------------+
| client      | ----> | server                  | <---- | worker, capacity K   |
| one request |       | threads + scheduler     |       | fork /bin/sh -c CMD  |
+-------------+       | in-memory job table     |       | pipe, timeout, wait  |
                      | jobs.log + out/T5-N     |       +----------------------+
                      +-------------------------+
```

Clients and workers initiate TCP connections to the server. Each client connection carries one request. A worker registers once and keeps its connection for multiple jobs. The server owns the job table and scheduling decision; the worker owns child processes and limits. Durable state is stored in `jobs.log`, while completed output is stored in one file per job under `out/`.

## 2. The protocol

All control messages are newline-terminated UTF-8/ASCII lines, read and written in loops. A line is at most 4095 bytes. The only binary part is an output payload, whose exact length is declared by its preceding header.

| Direction | Message | Answer or effect |
|---|---|---|
| Client -> server | `SUBMIT timeout priority command` | Server journals the accepted job, then replies `T5-N`. |
| Client -> server | `STATUS id` | `id QUEUED`, `RUNNING`, `DONE n`, `KILLED TIMEOUT`, `KILLED SIGNAL n`, `CANCELLED`, or `UNKNOWN`. |
| Client -> server | `CANCEL id` | `id CANCELLED`, `ALREADY FINISHED`, or `UNKNOWN`. |
| Client -> server | `FETCH id` | `OUTPUT length\n` followed by exactly `length` raw bytes; no trailing newline is added. |
| Worker -> server | `WORKER K` | Registers capacity; server replies `OK`. |
| Server -> worker | `RUN id timeout command` | Worker executes `/bin/sh -c command`. |
| Server -> worker | `CANCEL id` | Worker kills the job process group and reaps it. |
| Worker -> server | `RESULT id DONE code length` | Followed by exactly `length` combined stdout/stderr bytes. |
| Worker -> server | `RESULT id KILLED TIMEOUT length` | Timeout result plus payload. |
| Worker -> server | `RESULT id KILLED SIGNAL signal length` | External-signal result plus payload. |
| Worker -> server | `RESULT id CANCELLED length` | Cancel result plus payload. |

Malformed client requests receive `ERROR INVALID_REQUEST`; internal persistence failures receive `ERROR INTERNAL_ERROR`. Partial lines and partial payloads are rejected. Shared worker-socket writes are protected so a header and payload cannot interleave with another result.

## 3. The policy and a trace that proves it

The scheduler uses priority with aging. Priority 9 is highest; every five seconds in `QUEUED` raises effective priority by one up to 9. The highest effective priority runs first, and equal priorities are resolved by submission sequence, so aging prevents starvation while preserving FIFO ties.

Real run on commit `3b6b952`, with no worker connected during submission:

```text
submitted: low=T5-1 priority=0 waited=6s; high=T5-2 priority=1
after worker connected:
T5-1 RUNNING
T5-2 QUEUED
final states:
T5-1 DONE 0
T5-2 DONE 0
outputs:
aged-low
newer-high
```

After six seconds, T5-1 had effective priority 1. It tied the newly submitted T5-2 and won the FIFO tie-break, demonstrating both aging and stable ordering.

## 4. Part 2: the journal

`jobs.log` is append-only. Records are `SUBMIT id timeout priority command` and `STATE id state`, where state is `QUEUED`, `RUNNING`, `DONE code`, `KILLED TIMEOUT`, `KILLED SIGNAL n`, or `CANCELLED`. Under the job-table mutex, the server appends and fsyncs the journal record before changing visible state or replying. For a terminal result, output is fsynced to a temporary file and renamed into `out/id` before the terminal state is journalled.

Restart order is: create or validate `out/`; call `journal_open()` to repair any half-written tail and open the append descriptor; replay each complete recognized line through a separate read descriptor without duplicating it; reconstruct the table and largest issued id; durably convert every recovered `RUNNING` job to `QUEUED`; then listen and schedule. Finished states and output survive, queued jobs remain queued, and new ids continue after the previous maximum.

Execution is at least once. For example, `printf 'charge\n' >> billing.log` is unsafe to run twice because a server crash can occur after the command changes the file but before its final result is durable; recovery requeues the job and appends a duplicate charge.

## 5. One real failure

During integration review, all functional tests passed, but GCC 13 static analysis reported:

```text
src/server.c:380: warning: double 'close' of file descriptor 'fd'
[-Wanalyzer-double-close] [CWE-1341]
```

`store_output()` used `close(fd)` inside a condition. If that close returned an error, `fd` stayed non-negative and cleanup called `close(fd)` again. In a multithreaded process the descriptor number could already have been reused, so the second close could affect an unrelated file or socket. The fix stores the close result, immediately sets `fd = -1`, and only renames after a successful close. The same review initialized `struct parsed_result` to zero to remove indeterminate result fields. Commit `75e1884` contains both fixes. Afterwards `make -B all`, all 13 acceptance rows, the load checks, and GCC `-fanalyzer` passed without warnings.

## 6. Who owns what

| Component | Owner |
|---|---|
| Protocol and Client | Maxamadjonov Sharofiddin |
| Scheduler and Policy | Allanazarov Husinboy |
| Worker and Limits | O'rmonov Azamat (team leader) |
| Durability and Recovery | Mirzahmadov Fayzirahmon |
| Operations and Report, including Testing and Load | Maxamadjonov Sharofiddin |

Final validation on Ubuntu Linux in GCC 13: clean build with no compiler warnings; protocol tests passed; 16 client tests passed; 10 worker tests passed; acceptance rows 1–13 passed; concurrent load rows 7–8 passed; GCC `-fanalyzer` reported no issues.
