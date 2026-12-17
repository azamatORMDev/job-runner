# Report outline (maximum four pages)

## 1. Design in one diagram
TODO: Add the actual client, server and worker machines, connections, job table and journal.

## 2. The protocol
The client connects over TCP and sends one newline-terminated request per connection: `SUBMIT timeout priority command`, `STATUS id`, `CANCEL id`, or `FETCH id`. Replies are newline-terminated, except that `OUTPUT length` is followed by exactly that many raw bytes. The client checks arguments and response syntax, prints raw fetch bytes without adding a newline, and closes its socket. Shared helpers repeat interrupted and partial socket operations; concurrent writers must synchronize the entire message.

TODO: Describe the worker messages and verify the protocol against the integrated system.

## 3. The policy and a trace that proves it
TODO: Describe the implemented scheduler and include a trace from a real run.

## 4. Part 2: the journal
TODO: Explain actual journal records and restart order; give an example command that is unsafe to execute twice.

## 5. One real failure
On Ubuntu WSL, `make test` passed the C protocol suite and 14 Python mock-server client tests. The protocol suite forces short sends and receives and EINTR with linker wrappers. Client tests include binary output, invalid arguments and malformed replies. These are isolated unit tests, not full integration or load results.

TODO: Record a real project failure, its log, diagnosis and fix. Add real load and integration results.

## 6. Who owns what
Protocol/client, operations, report and testing: Sharofiddin Maxamadjonov. Scheduler: Husinboy Allanazarov. Worker and team leader: Azamat O'rmonov. Durability: Fayzirahmon Mirzahmadov. TODO: update README to identify team 5 and its leader so both agree.
