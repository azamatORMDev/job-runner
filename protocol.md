
# Team 5 - Job Runner Protocol

Status: final agreed contract.

## 1. Transport

- All communication uses TCP.
- The server listens on the specified port.
- Clients and workers connect to the server.
- Regular messages end with a newline (\n).
- A line is at most 4095 bytes, excluding the terminating newline.
- Messages must be read and written in loops.
- An incomplete message at EOF must be discarded.
- Output data uses length-prefixed framing.

## 2. Client to Server

SUBMIT <timeout> <priority> <command>
STATUS <job_id>
CANCEL <job_id>
FETCH <job_id>

Examples:

SUBMIT 10 0 echo hello
STATUS T5-1
CANCEL T5-1
FETCH T5-1

Rules:
- Timeout is an integer from 1 to INT_MAX seconds, inclusive.
- Priority must be between 0 and 9.
- Default priority is 0.
- The command is the remaining part of the line.
- Commands must not contain newline characters.
- Maximum command length is 2048 bytes.
- Each client connection handles one request.

## 3. Server to Client

Submit response:

T5-1

Status responses:

T5-1 QUEUED
T5-1 RUNNING
T5-1 DONE 0
T5-1 DONE 3
T5-1 KILLED TIMEOUT
T5-1 KILLED SIGNAL 9
T5-1 CANCELLED

Cancel responses:

T5-1 CANCELLED
T5-1 ALREADY FINISHED

Error responses:

T5-99 UNKNOWN
T5-1 NOT FINISHED
ERROR INVALID_REQUEST
ERROR INTERNAL_ERROR

## 4. Worker to Server

Worker registration:

WORKER <capacity>

This must be the first message on a worker connection. Registration occurs
exactly once per connection; the server replies `OK`. Capacity K is a positive
integer, with a default of 1 when the worker is started without a capacity.

Example:

WORKER 2

Job result:

RESULT <job_id> DONE <exit_code> <length>
RESULT <job_id> KILLED TIMEOUT <length>
RESULT <job_id> KILLED SIGNAL <signal> <length>
RESULT <job_id> CANCELLED <length>

The RESULT header ends with a newline.
Exactly <length> raw output bytes follow the header.
The length must be between 0 and 65536 bytes, inclusive. The server marks a
job finished only after it receives the complete header and payload.

Example:

RESULT T5-1 DONE 0 6
hello

## 5. Server to Worker

Registration response:

OK

Job dispatch:

RUN <job_id> <timeout> <command>

Job cancellation:

CANCEL <job_id>

Examples:

RUN T5-1 10 echo hello
CANCEL T5-1

Worker connections remain open for multiple jobs.

## 6. Output Framing

Successful FETCH response:

OUTPUT <length>

The header ends with a newline.
Exactly <length> raw bytes follow the header.
No extra newline or end marker is added.

The output contains combined stdout and stderr.
The maximum stored output is 65536 bytes (64 KiB).
The worker must continue draining excess output.

## 7. Client Exit Codes

0 - Successful request
1 - Invalid request, unfinished fetch, already finished
cancellation, or protocol/internal error
2 - Unknown job ID
3 - Cannot connect to the server

The client prints successful responses to stdout.

NOT FINISHED and ERROR responses go to stderr.
UNKNOWN and ALREADY FINISHED go to stdout.
FETCH prints only the raw output bytes.

## 8. Job IDs and Persistence

Job IDs use the following format:

T5-1, T5-2, T5-3, ...

The prefix is exactly `T5-` and the decimal number must be positive.

The server writes accepted jobs to jobs.log before
returning their IDs.

Output must be stored before a job is marked finished.

After a server restart:
- Finished jobs keep their final states and output.
- QUEUED jobs remain QUEUED.
- RUNNING jobs return to QUEUED.
- Job IDs are never reused.

## 9. Concurrency Rules

- The server supports at least 8 concurrent clients.
- A worker runs at most its registered capacity.
- Writes to a shared socket must be synchronized.
- Hold the same per-socket write lock for an entire message, including a
  RESULT header and its complete raw payload, so messages cannot interleave.
- Running cancellation is confirmed after the worker
  stops and reaps the job.
- The server releases the worker slot after receiving
  the final result.

## 10. Worker Disconnect

- On a worker socket error, the worker kills and reaps all of its child
  processes and exits.
- The server removes the disconnected worker and its slots, and records the
  transition of its RUNNING jobs back to QUEUED in the journal.
- A requeued job may execute again. Execution is therefore at least once;
  commands with non-idempotent side effects may run more than once.

## 11. Malformed and Incomplete Messages

- For a malformed client request, the server sends `ERROR INVALID_REQUEST`
  and closes the connection.
- For an overlong line, a line containing NUL, or an incomplete line at EOF,
  discard the message and close the connection.
- For an invalid worker message or incomplete RESULT payload, the server
  stores no partial result, closes the worker connection, and applies the
  worker-disconnect rules. A job becomes finished only after the entire valid
  RESULT header and payload have arrived.
