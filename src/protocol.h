/* protocol.h — wire protocol shared by server, worker and client.

   Every message is one text line ending in '\n'. The only exception is a
   length-prefixed payload (job output), which follows its header line as
   exactly <len> raw bytes.

   ---- Client -> Server -------------------------------------------------
   SUBMIT <timeout_sec> <shell command...>   -> OK <id>
   STATUS <id>                               -> OK <id> QUEUED|RUNNING|KILLED|CANCELLED
                                             -> OK <id> DONE <exit_code>
   FETCH <id>                                -> OK <id> <len>\n<len bytes of stdout+stderr>
                                                (only once the task is finished)
   CANCEL <id>                               -> OK <id> CANCELLED
   QUIT                                      -> OK BYE   (server closes connection)
   Any error                                 -> ERR <reason>

   <id> is written "T04-<n>"; a bare number "<n>" is accepted too.

   ---- Worker <-> Server ------------------------------------------------
   W->S  WORKER <slots>                      -> OK WORKER <worker_id>
   S->W  JOB <id> <timeout_sec> <command...>
   S->W  KILL <id>                           (cancel a running job)
   W->S  RESULT <id> DONE <exit_code> <len>\n<len bytes>
   W->S  RESULT <id> KILLED <signal> <len>\n<len bytes>
         (KILLED = worker killed the job's process group: timeout or KILL)

   ---- Task states ------------------------------------------------------
   QUEUED -> RUNNING -> DONE | KILLED
   QUEUED | RUNNING -> CANCELLED
   A RUNNING task whose worker disconnects goes back to QUEUED.            */
#ifndef PROTOCOL_H
#define PROTOCOL_H

#define DEFAULT_PORT     9000
#define TASK_PREFIX      "T04-"

#define MAX_LINE         8192      /* longest accepted protocol line         */
#define MAX_CMD          4096      /* longest accepted shell command         */
#define MAX_OUTPUT       65536     /* captured output per job (rest dropped) */
#define MAX_TIMEOUT      86400     /* 1 day                                  */
#define MAX_SLOTS        64        /* max parallel jobs per worker           */

#endif
