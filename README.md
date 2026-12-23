# csub

csub submits jobs to an LSF cluster from inside a sandbox, and runs those jobs in a sandbox too.

AI agents that write and run code should work in a constrained container. If such an agent
could call `bsub` directly, its code would run on the cluster outside any sandbox. With csub,
the agent never talks to LSF. It sends a job request to a broker. The broker runs as the user,
checks the request against a policy the agent cannot change, and submits a job that runs the
command inside a rootless podman container with the same image and the same mounts as the
agent.

Jobs can submit jobs the same way. An agent loop can itself run as a job, and a long training
run can checkpoint and queue its own successor.

Humans use the same tool. csub is meant to be the only way sandboxed code reaches the cluster.

## How it works

```
agent sandbox                    LSF host, outside the sandbox        compute node
───────────────────              ─────────────────────────────        ─────────────────────────────────
csub CLI / MCP / Python ─unix──▶ csub-broker ──bsub──▶ LSF ──────────▶ wrapper.sh
                                 (reads policy)                        ├─ csub-broker --serve csub.sock
                                                                       └─ podman-run.sh … -- command
                                                                            └─ csub … ─unix─▶ broker ─▶ bsub
```

- **Client.** The `csub` command, the `csub-mcp` MCP server and the `csub` Python package. All
  three use the same library.
- **Broker.** `csub-broker` reads one JSON request and writes one JSON response. It validates
  the request, renders a wrapper script, and calls `bsub`, `bjobs` or `bkill`. It runs only on
  LSF hosts.
- **Transports.** `unix` from a sandbox: a Unix socket served from outside it, by a broker
  (`csub-broker --serve`, started by a job's wrapper or by you) or, on a host where `bsub` does
  not work, by `csub relay`, which forwards each request over ssh to the broker on the submit
  host. Without a sandbox: `local` on an LSF host, `ssh` elsewhere (a key whose only allowed
  command is the broker).
- **Sandbox.** Jobs run in `podman-run.sh` or `sandbox-run.sh` (bwrap) from
  [agentic-sandbox](https://github.com/JaneliaScientificComputingSystems/agentic-sandbox),
  which handles rootless podman under LSF, GPUs, network isolation and cleanup.

## Security model

- The agent sends a structured request, never raw `bsub` or `podman` flags. The broker decides
  image, mounts, network and identity from its own policy.
- Mounts keep their host paths inside the container. Each mount must be a real (non-symlink)
  directory under an allowed root. The user's home directory is never mounted.
- Jobs have no network unless the request lists hosts that the policy allows. Allowed hosts are
  reached through an HTTP(S) allowlist proxy. The hosts the policy lists for an agent mode
  (`[agents]`) are added to a job that requests that mode whether or not `allowed_hosts` names
  them; enabling a mode is the decision to allow them.
- The broker and the wrapper never write to paths the agent can write to. Broker state lives
  in `~/.csub`, which is never mounted. Job output is written from inside the sandbox.
- LSF spools the job script at submit time, so it cannot be changed afterwards. LSF honours a
  `#BSUB` line anywhere in that script, so agent text may not contain one, and paths may not
  contain control characters such as a newline.
- Extra `bsub` flags (`lsf_extra`) are accepted only if the policy lists the flag by name. Flags
  that run a command or read a file outside the sandbox (`-E`, `-L`, `-f`, `-jsdl`, ...) cannot
  be listed.
- Environment variables are set inside the sandbox, never on the `bsub` command line.
- The policy file lives outside every mount and is read on every request.
- A session may not have more than `max_pending_per_session` jobs pending at once (default
  100). The other limits are per job; this is the one that bounds a loop that keeps
  resubmitting itself.
- Checks happen only in the broker, on an LSF host. `csub relay` forwards requests unchanged.

## Using it

### CLI

```sh
csub probe                                         # queues, limits, images, allowed hosts

csub submit --cpus 4 --mem 32G --walltime 30 -- python train.py --epochs 3
csub submit --gpus 1 -q gpu --walltime 120 --name finetune -- python finetune.py
csub submit --allow pypi.org --allow files.pythonhosted.org --scratch --walltime 20 -- sh -c 'pip install --user x && python run.py'
csub submit --wait -- python check.py              # submit, wait, print output

csub status                                        # all jobs of this session, with what each used
csub wait 1234 1235 --timeout 600
csub logs 1234 --tail 50
csub kill 1234
```

Size jobs in `--cpus`, `--mem` and `--walltime`. The broker converts them into LSF slots and
picks a CPU queue from the walltime. GPU jobs name a GPU queue.

`csub status` also reports what each job used, so the next one can be sized from it: CPU time,
run time, the most memory it used (`MAXMEM`) and the memory it was given (`MEMLIM`). With
`--json` and in the Python and MCP results these are `cpu_time_s`, `run_time_s`, `max_mem_mb`,
`avg_mem_mb` and `mem_limit_mb`. The figures are LSF's: from `bjobs` while it lists the job, and
afterwards from the summary LSF wrote at the end of the job's output. A figure LSF does not have,
such as anything for a job still pending, is empty.

When LSF itself ended a job, `REASON` is LSF's code for why: `TERM_MEMLIMIT` (it used more memory
than it was given), `TERM_RUNLIMIT` (it ran past its walltime), `TERM_OWNER` (it was killed). The
full line, as LSF words it, is `exit_reason` with `--json` and in the Python and MCP results, from
the same two places as the figures. It is empty for a job that finished or failed by itself.

For a job that waits, `REASON` is the start of LSF's reason why ("Job slot limit reached",
"Job dependency condition not satisfied"), `WAITED` is how long it has been pending, and for a
job that runs `LEFT` is what remains of its walltime. With `--json` and in the Python and MCP
results these are `pend_reason` (LSF's whole sentence, only while the job is pending),
`pend_time_s` (also how long a job waited before it started), `time_left_s` (only while the job
runs) and `start_time` (ISO 8601, the submit host's local time with its offset from UTC, such
as `2026-12-06T23:33:57-05:00`). They come from `bjobs` only:
once LSF no longer lists a job they are empty. An array job reports the reason of its first
waiting element, the longest wait and the earliest start, and no time left.

Exit codes: 0 ok, 1 job failed, 2 invalid request, 3 policy violation, 4 transport error,
5 LSF error, 6 not found, 7 broker misconfigured, 8 broker internal error, 124 timeout, 130
interrupted. `csub wait` and `csub submit --wait` on a single job exit with that job's own
code when it is 1 to 125, so a job that exits 3 looks like a policy violation; a script that
must tell them apart reads `--json`.

A job's own exit code can also be one the wrapper set: 91 to 98 mark a failure before the
command ran (no broker socket or request, no scratch, no job directory, `cd` failed); 130,
141 and 143 mean the job was ended by a signal, SIGINT, SIGUSR2 or SIGTERM. `csub kill` ends
a job with 130 (LSF sends SIGINT first) and walltime expiry with 141 (SIGUSR2 is the warning);
`REASON` says which (`TERM_OWNER`, `TERM_RUNLIMIT`).

### Python

```python
import csub

r = csub.submit(command=["python", "train.py"], cpus=8, mem_mb=64000, walltime_min=60)
result = csub.wait([r.job_id], timeout_s=3600)
print(result.jobs[0].status.state, result.jobs[0].stdout_tail)
print(csub.logs(r.job_id).stderr)
```

Checkpoint and resubmit, from inside a job:

```python
import csub, sys

if training_finished():
    sys.exit(0)  # the last successor stops the chain

me = csub.self_job()  # job id, walltime, deadline
csub.submit(  # successor runs when this job ends, however it ends
    command=[sys.executable, "train.py"],
    walltime_min=me.walltime_min,
    depends_on=[{"job_id": me.job_id, "when": "ended"}],
)
while not training_finished():
    train_step()
    if me.seconds_left() < 300:
        save_checkpoint()
        break
```

### MCP

```json
{"mcpServers": {"csub": {"command": "csub-mcp"}}}
```

Tools: `csub_probe`, `csub_submit`, `csub_status`, `csub_wait`, `csub_kill`, `csub_logs`.
Policy rejections come back as tool errors, so the agent can fix its request.

## Job request

| field          | meaning                                                            |
| -------------- | ------------------------------------------------------------------ |
| `command`      | argv list, or a script body with `shell: true`                     |
| `shell`        | `true`: `command` is a script body run by `/bin/sh` (default `false`) |
| `cwd`          | working directory; must be in a read-write mount                   |
| `name`         | job name; other characters than `[A-Za-z0-9_.-]` become `_`, long names are cut; refused if it contains your user name or a component the policy forbids (`spark`, `janelia`, `master`, `int` by default) |
| `cpus`         | cores (default 1)                                                  |
| `mem_mb`       | memory in MB                                                       |
| `gpus`         | number of GPUs; needs a GPU queue                                  |
| `gpu_mem_gb`   | minimum GPU memory, on queues that mix GPU models                  |
| `walltime_min` | hard runtime limit in minutes                                      |
| `queue`        | optional for CPU jobs, required for GPU jobs                       |
| `image`        | container image; must be allowed by the policy. Under bwrap there is no image: leave it out or give the policy's default, anything else is refused |
| `env`          | environment variables; names must be allowed by the policy. `HOME`, `PATH`, `TMPDIR`, `USER`, `LOGNAME`, `SHELL`, `CUDA_VISIBLE_DEVICES` and names starting `LSB_`, `LSF_`, `CSUB_` are always refused |
| `allow_hosts`  | hosts the job may reach over HTTP(S); default none. A name is that host only; `*.example.org` is every host under it |
| `scratch`      | private node-local scratch directory as `TMPDIR`                   |
| `agent`        | run an agent harness in the job, e.g. `claude`; see `[agents]` in the policy |
| `depends_on`   | job ids, or `{job_id, when}` with `when` = `done`, `ended`, `exit` |
| `mounts`       | `{path, mode}`; filled in by the client from `CSUB_MOUNTS`         |
| `session`      | job group; filled in by the client                                 |
| `lsf_extra`    | extra `bsub` flags, one per entry (`-flag` or `-flag value`); only flags the policy lists. A listed `-P` is still refused when the policy sets `project`, and `-R` with `nodes` |
| `array`        | an array job of this many elements, numbered 1 to `array`; see [Array jobs](#array-jobs) |
| `array_concurrent` | with `array`: at most this many elements running at once       |
| `nodes`        | a multi-node job on this many whole nodes; see [Multi-node jobs](#multi-node-jobs) |

The broker answers with the job id and the resolved request: queue, slots, walltime, mounts and
an estimated maximum cost.

## Array jobs

`array: N` (CLI: `--array N`) submits one job with N elements, numbered 1 to N. Every element
runs the same command in its own sandbox, exactly as a single job does, with `CSUB_ARRAY_INDEX`
set to its number and `CSUB_ARRAY_SIZE` to N. `array_concurrent: M` (`--array-concurrent M`)
keeps at most M of them running at once.

```
csub submit --array 200 --array-concurrent 20 -- python sweep.py
csub status                      # one line per array: RUN 37/200 done, 2 failed
csub logs 123456 --index 17      # one element's output
csub kill 123456                 # every element
```

- **One job id.** Status reports the array as a whole, with a count per state and the indices
  that failed (the first 100): `RUN` while anything runs, `PEND` or `SUSP` while anything
  waits, then `EXIT` if any element failed, `UNKNOWN` if an element left no record, else
  `DONE`. The exit code is the highest of its elements. Kill and `depends_on` take the
  array's id; a single element cannot be killed or depended on. A dependency on an array
  follows that state: `done` waits for every element to succeed, `exit` for the array to end
  with at least one failed element, `ended` for every element to end.
- **Output** of element `i` is in `<cwd>/.csub/jobs/<job_id>/<i>/stdout` and `stderr`.
- **What it used.** The figures `csub status` reports are for the array as a whole: the highest
  peak memory and the longest run time of any element, the CPU time of all elements together,
  and the memory each element was given. There is no average memory for an array.
- **Limits.** `limits.max_array_size` bounds N (default 20000; 0 forbids array jobs). The cost
  cap (`max_estimated_cost_usd`) applies to the whole array, since an array is one request: the
  elements' estimates are added up. The response gives the estimate for one element and for
  the array. A pending array counts as one job against `max_pending_per_session`.
- **Child jobs.** An element can submit jobs like any other job, array jobs included.

To rerun the elements that failed, submit a second, smaller array whose elements look up which
original index they stand for. Status names the failed indices (the first 100):

```
csub --json status 123456        # "array": {"failed": [3, 17, 42], ...}
printf '3\n17\n42\n' > failed.txt
csub submit --array 3 -- sh -c 'python sweep.py --index "$(sed -n "${CSUB_ARRAY_INDEX}p" failed.txt)"'
```

Element 1 of the new array reruns index 3, element 2 reruns 17, and so on, so the program must
take its index as an argument. The same pattern runs any sparse set of indices. The rerun is a
new job with its own id and output directory. Index lists (`--array 3,17,42`) and rerunning
failed elements in place are not supported.

## Multi-node jobs

`nodes: N` (CLI: `--nodes N`) submits one job on N whole nodes, for work that spreads over
nodes itself: `torchrun`, Ray, anything that connects its workers over TCP. The command runs
once on every node, each run in its own sandbox. The job script, which stays outside the
sandboxes, starts them with `blaunch`.

```
csub submit --nodes 2 --queue gpu_h200_parallel -- sh -c '
  torchrun --nnodes "$CSUB_NODES" --nproc-per-node 8 --node-rank $((CSUB_NODE_INDEX - 1)) \
    --rdzv-endpoint "$CSUB_HEAD_ADDR:$CSUB_HEAD_PORT" train.py'
csub logs 123456 --index 2       # one node's output
```

- **What each run is given.** `CSUB_NODES` is N and `CSUB_NODE_INDEX` is 1 to N. Node 1 is
  the head: `CSUB_HEAD_ADDR` is its address and `CSUB_HEAD_PORT` a port on it that the other
  nodes can reach, for a rendezvous or a head process. `CUDA_VISIBLE_DEVICES` names the
  node's GPUs.
- **Whole nodes, sized by the queue.** A queue takes multi-node jobs when the policy gives it
  `node_slots`, and then it takes nothing else. The job gets every slot and GPU of each node,
  so `cpus`, `mem_mb` and `gpus` are not given. `csub probe` marks such queues in its `NODE`
  column (`node_slots` and `node_gpus` with `--json`).
- **Network.** A worker is on the node's own network, so the job's nodes reach each other at
  full speed. Nothing limits where a worker connects: the host allowlist of ordinary jobs
  does not apply to it. It holds no keys or tokens and has no broker. `node_ib = true` on a
  queue adds the InfiniBand devices. See "Multi-node jobs" in the agentic-sandbox README.
- **One job id.** Status, wait, kill and `depends_on` work as for any job. The exit code is
  that of the first worker to fail. The other workers are stopped then, so a job does not
  hold its nodes waiting for a node that is gone. Status names the nodes whose worker failed:
  `"nodes": {"size": 2, "failed": [2]}`. `exit_reason` is what LSF reports, not why a worker
  failed: if a worker exits 7 and the launcher kills the remaining workers, status reports
  exit code 7 and the reason `TERM_OWNER`. The usage figures are LSF's for the whole job.
- **Output** of node `i` is in `<cwd>/.csub/jobs/<job_id>/<i>/stdout` and `stderr`.
- **Limits.** `limits.max_nodes` bounds N (default 4; 0 forbids multi-node jobs).
  `max_slots` and `max_gpus` do not apply, since the job takes whole nodes. The cost cap does.
- **Not with** `array`, `allow_hosts` or `agent`. A worker has no broker, so it cannot submit
  jobs. The agent that submitted the job can.
- **Requirements.** The broker's `state_dir` must be on storage every node sees (a home
  directory on NFS is), and the sandbox scripts must be agentic-sandbox with `--host-net`
  and `--ib`. Under podman every node pulls the image before any worker starts.

## Inside a job

Output goes to `<cwd>/.csub/jobs/<job_id>/stdout` and `stderr`. `HOME` is
`<cwd>/.csub/home`. With `inject_client = true` in the policy (the default) the wrapper mounts
the installed client into the sandbox, so `csub` and `import csub` work in any image that has
`python3`. The workers of a multi-node job have no broker and get no client.

| variable              | value                                          |
| --------------------- | ---------------------------------------------- |
| `CSUB_JOB_ID`         | this job's id                                  |
| `CSUB_ARRAY_INDEX`    | in an array job: this element's number, from 1 |
| `CSUB_ARRAY_SIZE`     | in an array job: the number of elements        |
| `CSUB_NODES`          | in a multi-node job: the number of nodes       |
| `CSUB_NODE_INDEX`     | in a multi-node job: this node's number, from 1 |
| `CSUB_HEAD_ADDR`      | in a multi-node job: the address of node 1     |
| `CSUB_HEAD_PORT`      | in a multi-node job: a port on node 1 the other nodes can reach |
| `CSUB_WALLTIME_MIN`   | the job's walltime                             |
| `CSUB_DEADLINE_EPOCH` | when the job will be killed (Unix time), at the latest: it counts from the sandbox start, LSF from dispatch |
| `CSUB_MOUNTS`         | this job's mounts (the default for child jobs) |
| `CSUB_SESSION`        | session; child jobs join it                    |
| `CSUB_IMAGE`          | this job's image (the default for child jobs); empty under bwrap |
| `CSUB_TRANSPORT`      | `unix`; not set in a multi-node worker         |
| `CSUB_SOCKET`         | the per-job broker socket; not set in a multi-node worker |
| `HOME`                | `<cwd>/.csub/home`                             |
| `USER`, `LOGNAME`     | your user name                                 |
| `TMPDIR`              | the scratch directory, with `scratch`          |
| `CUDA_VISIBLE_DEVICES` | the job's GPUs, in a GPU job                  |
| `LSB_JOBID`, `LSB_JOBINDEX`, `LSB_DJOB_NUMPROC` | LSF's job id; in an array job the element's index; the slot count where LSF sets it |
| `PATH`, `PYTHONPATH`  | prefixed with the mounted csub client, with `inject_client` |

Child jobs cannot exceed their parent: mounts must lie inside the parent's (no read-only to
read-write), hosts must be among the parent's, and the image and session are the parent's. Status
and kill from inside a job see only the parent's session.

## Policy

The broker reads `~/.config/csub/broker.toml` on the submit host. Unknown keys are errors.

Keys marked "default" may be left out. Everything else shown is required unless the comment says
otherwise.

```toml
[broker]
default_image  = "ghcr.io/example/agent:latest"   # always accepted, whether or not allowed_images matches it
allowed_images = ["ghcr.io/example/*:*"]  # default []: only the default image; "*" does not cross "/"
allowed_roots  = ["/data/lab"]            # mounts must be below these; $HOME is always refused
denied_roots   = ["/data/lab/private"]    # default []: ... and never below these
readonly_roots = ["/data/lab/raw"]        # default []: forced read-only
sandbox        = "podman"                 # default; or "bwrap" (no image, no rootless podman; GPU jobs need sandbox-run.sh --gpu)
sandbox_scripts_dir = "~/.local/share/csub/agentic-sandbox/scripts"  # default; holds podman-run.sh and sandbox-run.sh
state_dir      = "~/.csub"                # default; the broker's records, never mounted
scratch        = true                     # default; jobs may ask for node-local scratch ...
scratch_root   = "/scratch"               # default; ... created as <scratch_root>/<user>/csub/<job id>[.<index>]
keep_id        = true                     # default; podman-run.sh --keep-id (container user = you)
inject_client  = true                     # default; mount the csub package into every job so `csub` works inside
allowed_hosts  = ["pypi.org", "files.pythonhosted.org"]  # default []; globs allowed; "*" also crosses dots.
                                          # A plain name admits only that host; a job gets
                                          # subdomains only by asking for "*.example.org".
env_allow      = ["OMP_NUM_THREADS"]      # default []; globs. HOME PATH TMPDIR USER LOGNAME SHELL
                                          # CUDA_VISIBLE_DEVICES and LSB_* LSF_* CSUB_* are always refused
lsf_extra_allow = []                      # default; bsub flags jobs may add, e.g. ["-R", "-sp"] or
                                          # ["-R select\\[\\w+\\]"] (flag, then a regex for its value)
forbidden_name_tokens = ["spark", "janelia", "master", "int"]  # default; refused as a component of a job name
max_name_len   = 64                       # default; longer names are cut (minimum 8)

# Agents starting agents: a job may request `agent = "<mode>"`; the launcher then binds that
# harness's CLI, a throwaway copy of the submitter's settings and the credentials file, and the
# listed hosts are added to the job's allow_hosts, whether or not allowed_hosts names them.
# Modes: claude, opencode. Omit the table to refuse.
# Only the bwrap launcher binds the CLI from $HOME; under podman the image must ship it.
[agents]
claude = ["api.anthropic.com", "claude.ai", "platform.claude.com"]

[limits]
max_slots = 64                            # default 128; single-node jobs
max_gpus = 4                              # default 8
max_walltime_min = 2880                   # default 20160 (14 days)
max_estimated_cost_usd = 50               # default 200; per request (an array's elements add up); 0 = no cap
max_pending_per_session = 100             # default; pending jobs per session before submit is refused; 0 = no cap
max_array_size = 20000                    # default; elements per array job; 0 = no array jobs
max_nodes = 4                             # default; nodes per multi-node job; 0 = no multi-node jobs
default_cpu_walltime_min = 60             # default; walltime of a CPU job that gives none, capped by the queue
default_gpu_walltime_min = 120            # default; the same for GPU jobs
slot_price_usd_per_hour = 0.05            # default
cpu_short_queue = "short"                 # default; used when the walltime fits its maximum
cpu_default_queue = "long"                # default "local"; both must be CPU queues defined below

[queues.short]                            # at least one queue; mem_per_slot_mb and max_walltime_min are required
mem_per_slot_mb = 8192
max_walltime_min = 60

[queues.long]
mem_per_slot_mb = 8192
max_walltime_min = 2880

[queues.gpu]
mem_per_slot_mb = 16384
max_walltime_min = 1440
gpu = true                                # default false
slots_per_gpu = 8                         # required on a GPU queue; more slots than this per GPU are refused
gpu_price_usd_per_hour = 0.5              # default 0
gmem_allowed = true                       # default false; jobs may ask for gpu_mem_gb (a queue that mixes GPU models)
max_gpus = 2                              # optional; per job on this queue, within limits.max_gpus

[queues.gpu_parallel]                     # multi-node jobs only: whole nodes. A queue named *_parallel must have node_slots
mem_per_slot_mb = 16384
max_walltime_min = 1440
gpu = true
slots_per_gpu = 8
gpu_price_usd_per_hour = 0.5
node_slots = 64                           # the slots of one node of this queue
node_gpus = 8                             # the GPUs of one node; required with node_slots on a GPU queue
node_ib = true                            # default false; also bind the InfiniBand devices

[lsf]
profile = "/etc/profile.d/profile.lsf.sh" # default; sourced before bsub/bjobs/bkill; must be readable; "" to skip
bsub = "bsub"                             # default; likewise bjobs = "bjobs", bkill = "bkill"
timeout_s = 120                           # default; per LSF command
norc = false                              # default; true: run LSF commands with bash --noprofile --norc
project = "mylab"                         # default ""; bsub -P: the lab or project jobs are billed to
umask = "022"                             # default; the job's umask ("002" for group-writable output)
```

Unknown keys, and a policy that grants a `bsub` flag the broker owns or that runs code outside
the sandbox, make the broker refuse every request with `broker_misconfigured`. `state_dir`,
`sandbox_scripts_dir`, `scratch_root` and the policy file itself must lie under your home
directory or outside every allowed root, so that no job can mount them.

Slots are computed as `max(cpus, ceil(mem_mb / mem_per_slot_mb))`. Every job gets a walltime;
the default is `default_cpu_walltime_min` or `default_gpu_walltime_min`, capped by the queue. A
walltime above the queue's or the policy's maximum is refused, not shortened.

## Client configuration

Environment variables, or the same settings in `~/.config/csub/client.toml` under the key
without the `CSUB_` prefix, in lower case (`ssh_host = "..."`, `wait_max_poll_s = 10`). The
file is `$CSUB_CONFIG` if set, else `$XDG_CONFIG_HOME/csub/client.toml`, else
`~/.config/csub/client.toml`.

| variable          | meaning                                                                               |
| ----------------- | ------------------------------------------------------------------------------------- |
| `CSUB_CONFIG`     | path of the configuration file (environment only, not a key in the file)              |
| `CSUB_TRANSPORT`  | `ssh` (default), `local` or `unix`                                                    |
| `CSUB_SOCKET`     | broker or relay socket for the `unix` transport                                       |
| `CSUB_SSH_HOST`   | submit host; required for `ssh`, there is no default                                  |
| `CSUB_SSH_USER`   | user on the submit host                                                               |
| `CSUB_SSH_KEY`    | private key (default `~/.ssh/csub_rsa4096`)                                           |
| `CSUB_SSH_PORT`   | port (default 22)                                                                     |
| `CSUB_SSH_OPTS`   | extra `ssh` options; csub always sets `IdentitiesOnly=yes` and `IdentityAgent=none`, so a `ProxyJump` host that needs your agent must get `IdentityFile` or `IdentityAgent` in `~/.ssh/config` |
| `CSUB_MOUNTS`     | the sandbox's mounts, or without a sandbox the directories jobs may use, e.g. `/data/lab/project:rw,/data/ref:ro` |
| `CSUB_SESSION`    | session name (default: derived from the mounts)                                       |
| `CSUB_IMAGE`      | default image for jobs                                                                |
| `CSUB_BROKER_CMD` | broker command for `local`; for `ssh`, the remote command if the key has no forced command |
| `CSUB_WAIT_MAX_POLL_S` | longest pause between two status polls while waiting (default 30)                 |

## Requirements

- An LSF cluster where compute nodes can run `bsub`.
- Rootless podman on the compute nodes and a checkout of agentic-sandbox.
- Python 3.9 or newer on the submit host and compute nodes. The MCP extra needs Python 3.10.

Installation: [`deploy/INSTALL.md`](deploy/INSTALL.md).

## Development

```sh
pixi install
pixi run test                 # unit, integration (fake LSF, fake sandbox), ssh end-to-end
pixi run -e py39 test-py39    # on Python 3.9
pixi run lint
```