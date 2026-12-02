[README.md](https://github.com/user-attachments/files/35733514/README.md)
# 🚀 Project: Distributed Job Runner (Operating Systems)

## 👥 Team Details

* **Team Number:** 4
* **Team Leader:** Ligay Stanislav
* **Task ID Prefix:** `T4-` (e.g., `T4-1`, `T4-2`)
* 📌 Wire protocol details are documented in [`PROTOCOL.md`](PROTOCOL.md)

---

## 🛠️ Project Components & Ownership

Each team member owns specific files and is responsible for their implementation, error handling, and live code defense:

| Component | Owned Files | Description & Responsibilities | Owner |
| :--- | :--- | :--- | :--- |
| **Scheduler and Policy** | `src/server.c` | Core non-blocking TCP server (`poll()`), multi-client handling (8+ clients), scheduling policy (**Priority with Aging**), slot-aware job dispatching to workers, and graceful `SIGTERM` shutdown. | **Ligay Stanislav** |
| **Durability and Recovery** | `src/server.c` | Central job table and single-mutator state machine (`QUEUED`, `RUNNING`, `DONE`, `KILLED TIMEOUT`, `KILLED SIGNAL`, `CANCELLED`), queued/running `cancel` processing, worker disconnect recovery, and single-line record serialization (`job_serialize`). | **Ligay Stanislav** |
| **Worker and Limits** | `src/worker.c` | Worker node logic: single `run_job()` (`fork()`, `/bin/sh -c` execution), process groups (`setpgid`), combined `stdout`/`stderr` capture (64 KiB via `pipe()` and `dup2()`), timeout enforcement (`SIGKILL`), slot limit (`K`), and zombie prevention (`waitpid`). | **Li Andrey** |
| **Protocol and Client** | `src/client.c`<br>`src/protocol.h`<br>`src/net.h`<br>`PROTOCOL.md` | Line-oriented TCP wire protocol with length-prefixed output framing, non-blocking socket helpers, and CLI client (`submit`, `status`, `cancel`, `fetch`) with exact exit codes (`0`–`3`). | **Talibdjanov Mirjaxon** |
| **Operations, Testing & Report** | `Makefile`<br>`tests/self_check.sh`<br>`tests/test_policy.sh`<br>`report.pdf` | Build automation (`make`), Git repository structure, automated test scripts (§5.4 suite & scheduling trace), and the final 4-page PDF report. | **Tsoy Lev** |

---

## 📁 Directory Structure

```text
.
├── src/
│   ├── server.c          # Concurrent poll() server, job table, and Priority + Aging scheduler
│   ├── worker.c          # Remote job executor with process group, timeout, and K-slot control
│   ├── client.c          # Command-line interface for users (submit, status, cancel, fetch)
│   ├── protocol.h        # Shared TCP message prefixes, buffer limits, and constants
│   └── net.h             # Non-blocking socket and framed I/O helpers
├── tests/
│   ├── self_check.sh     # Automated §5.4 verification suite (16 checks)
│   └── test_policy.sh    # Scheduling trace generator (Priority + Aging)
├── Makefile              # Build automation script located at the repository root
├── PROTOCOL.md           # Wire protocol specification
└── README.md             # Project documentation, team roles, and run instructions
```

---

## 🚀 Building and Running

### Compilation

Run `make` in the repository root directory:

```bash
make
```

Three executables are generated in the root folder:
* `./server`
* `./worker`
* `./client`

> ⚠️ **Important Note:** Do not create folders named `server`, `worker`, or `client` in the root directory, as they will conflict with the compiled binaries.

### Running the System (Two Machines / VMs Setup)

1. **Start the Server (Laptop A):**
   ```bash
   ./server 5000
   ```
2. **Start the Worker (Laptop B — using Laptop A's LAN IP from `hostname -I`):**
   ```bash
   ./worker <SERVER_IP> 5000 2
   ```
3. **Submit and Manage Jobs via Client:**
   ```bash
   ./client <SERVER_IP> 5000 submit "echo hello && sleep 2" 10
   ./client <SERVER_IP> 5000 status T4-1
   ./client <SERVER_IP> 5000 fetch T4-1
   ./client <SERVER_IP> 5000 cancel T4-1
   ```

### Running Automated Tests

```bash
make test
bash tests/test_policy.sh
```
