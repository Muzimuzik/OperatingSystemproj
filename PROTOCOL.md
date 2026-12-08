# Wire Protocol Specification (Team 4)

All control messages are single UTF-8/ASCII lines terminated by `\n` (`\r\n` tolerated).
Binary job outputs are transferred with an explicit byte length prefix so arbitrary bytes (including `EOF`, empty lines, or missing trailing newlines) are preserved byte-for-byte.

---

## 1. Worker ↔ Server (TCP)

### Registration (first line after worker connects)
- **Worker → Server:** `WORKER <K>\n`
- **Server → Worker:** `OK\n`

### Job Dispatch
- **Server → Worker:** `RUN <id> <timeout_sec> <command>\n`

### Cancel Running Job
- **Server → Worker:** `CANCEL <id>\n`

### Job Completion Report
- **Worker → Server:**
  - `REPORT <id> DONE <exit_code> <out_len>\n<out_len raw bytes>`
  - `REPORT <id> KILLED TIMEOUT <out_len>\n<out_len raw bytes>`
  - `REPORT <id> KILLED SIGNAL <sig_num> <out_len>\n<out_len raw bytes>`
  - `REPORT <id> CANCELLED <out_len>\n<out_len raw bytes>`

Maximum captured output size is `65536` bytes (64 KiB). Output beyond 64 KiB is drained and discarded without closing the pipe (preventing `SIGPIPE`).

---

## 2. Client ↔ Server (TCP)

Each client opens one TCP connection, sends one command line, reads one response, and exits.

### Submit
- **Client → Server:** `SUBMIT <timeout_sec> <priority> <command>\n`
- **Server → Client:** `<id>\n` (e.g., `T4-1\n`) — client exits `0`.

### Status
- **Client → Server:** `STATUS <id>\n`
- **Server → Client:** one of:
  - `<id> QUEUED\n`
  - `<id> RUNNING\n`
  - `<id> DONE <exit_code>\n`
  - `<id> KILLED TIMEOUT\n`
  - `<id> KILLED SIGNAL <sig_num>\n`
  - `<id> CANCELLED\n`
  - `<id> UNKNOWN\n` (client exits `2`; all other statuses exit `0`)

### Cancel
- **Client → Server:** `CANCEL <id>\n`
- **Server → Client:**
  - `<id> CANCELLED\n` (client exits `0`)
  - `<id> ALREADY FINISHED\n` (client exits `1`)
  - `<id> UNKNOWN\n` (client exits `2`)

### Fetch
- **Client → Server:** `FETCH <id>\n`
- **Server → Client:**
  - `OK <out_len>\n<out_len raw bytes>` (client prints exact bytes to `stdout`, exits `0`)
  - `NOT_FINISHED\n` (client prints `<id> NOT FINISHED\n` to `stderr`, nothing to `stdout`, exits `1`)
  - `UNKNOWN\n` (client prints `<id> UNKNOWN\n` to `stdout`, exits `2`)

### Connection Failure
- If the client cannot connect to `<host>:<port>`, it prints `client: cannot connect to <host>:<port>\n` to `stderr` and exits `3`.

---

## 3. Scheduling Policy

**Priority with Aging**:
- Priority ranges from `0` (lowest, default) to `9` (highest).
- Effective priority is computed on dispatch as:
  `eff_priority = base_priority + (wait_seconds / 5)`
- Ties are broken in FIFO order (lowest job ID first).
- Aging guarantees that low-priority jobs cannot starve under continuous high-priority arrivals.
