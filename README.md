# csub

csub submits jobs to an LSF cluster from inside a sandbox, and runs those jobs in a sandbox too.

AI agents that write and run code should work in a constrained container. If such an agent
could call `bsub` directly, its code would run on the cluster outside any sandbox. With csub,
the agent never talks to LSF. It sends a job request to a broker. The broker runs as the user,
checks the request against a policy the agent cannot change, and submits a job that runs the
command inside a sandbox with the same image and the same mounts as the agent.

Jobs can submit jobs the same way. An agent loop can itself run as a job, and a long training
run can checkpoint and queue its own successor.

Humans use the same tool. csub should be the only way sandboxed code reaches the cluster: if
the sandbox can run `bsub` or `ssh` itself, csub adds nothing.

## How it works

```
agent sandbox                    submit host, outside the sandbox     compute node
───────────────────              ─────────────────────────────        ─────────────────────────────────
csub CLI / MCP / Python ─unix──▶ csub-broker ──bsub──▶ LSF ──────────▶ wrapper.sh
                                 (reads policy)                        ├─ csub-broker --serve csub.sock
                                                                       └─ podman-run.sh … -- command
                                                                            └─ csub … ─unix─▶ broker ─▶ bsub
```

- **Client.** The `csub` command, the `csub-mcp` MCP server and the `csub` Python package. All
  three use the same library.
- **Broker.** `csub-broker` reads one JSON request and writes one JSON response. It validates
  the request against the policy, renders the job script (the *wrapper*, which LSF runs on the
  compute node outside any sandbox) and calls `bsub`, `bjobs` or `bkill`. It runs only on a
  *submit host*: a machine where `bsub` works.
- **Sandbox.** Jobs run in `podman-run.sh` or `sandbox-run.sh` (bwrap) from
  [agentic-sandbox](https://github.com/JaneliaScientificComputingSystems/agentic-sandbox),
  which handles rootless podman under LSF, GPUs, network isolation and cleanup. The wrapper
  starts a broker for the job and binds its socket into the sandbox, so a job can submit jobs.
- **Session.** A named group of your jobs. `csub status` and `csub kill --all` act on one
  session. By default its name is derived from the mounts, so clients with the same mounts see
  the same jobs.

How the client reaches a broker depends on where it runs:

|                                           | without a sandbox      | in a sandbox you start                   |
| ----------------------------------------- | ---------------------- | ---------------------------------------- |
| `bsub` works (submit host, compute node)  | `CSUB_TRANSPORT=local` | socket from `csub-broker --serve`        |
| `bsub` doesn't work (workstation, laptop) | `ssh` to the broker (the default) | socket from `csub relay`, which uses ssh |

An agent that runs as a csub job needs none of this: the job provides the sandbox and the
socket. The `ssh` transport uses a dedicated key whose forced command is the broker, so the key
can run nothing else on the submit host. Setting these up is
[`deploy/INSTALL.md`](deploy/INSTALL.md); what each arrangement lets an agent reach is
[Using csub from a workstation that runs an agent](#using-csub-from-a-workstation-that-runs-an-agent).

## Quick start

After [`deploy/INSTALL.md`](deploy/INSTALL.md) steps 1 to 3, on the submit host, in a project
directory under one of the policy's allowed roots:

```sh
export CSUB_TRANSPORT=local CSUB_MOUNTS="$PWD:rw"
csub probe                                  # what the policy allows: queues, limits, roots, hosts
csub submit --wait -- hostname              # a first job; prints its output when it ends
csub status                                 # every job of this session
```

To connect an agent, continue with INSTALL step 4 and the examples below.

## Security model

- The agent sends a structured request, never raw `bsub` or `podman` flags. The broker decides
  image, mounts, network and identity from its own policy.
- Mounts keep their host paths inside the container. Each mount must be a real (non-symlink)
  directory under an allowed root. The user's home directory is never mounted.
- Jobs have no network unless the request lists hosts that the policy allows. Allowed hosts are
  reached through an HTTP(S) allowlist proxy.
- The broker and the wrapper never write to paths the agent can write to. The broker's records
  live in `state_dir` (default `~/.csub`), which no job can mount. Job output is written from
  inside the sandbox.
- LSF spools the job script at submit time, so it cannot be changed afterwards. LSF honours a
  `#BSUB` line anywhere in that script, so agent text may not contain one, and paths may not
  contain control characters such as a newline.
- Extra `bsub` flags (`lsf_extra`) are accepted only if the policy lists the flag by name;
  flags that would run a command or read a file outside the sandbox can never be listed.
- Environment variables are set inside the sandbox, never on the `bsub` command line.
- The policy file lives outside every mount and is read on every request.
- Per-job limits bound each request; `max_pending_per_session` bounds a loop that keeps
  resubmitting itself.
- Checks happen only in the broker, on a submit host. `csub relay` forwards requests unchanged.

## Using it

### CLI

```sh
csub probe                                         # queues, limits, images, allowed hosts

csub submit --cpus 4 --mem 32G --walltime 30 -- python train.py --epochs 3
csub submit --gpus 1 -q gpu_short --walltime 60 --name finetune -- python finetune.py
csub submit --allow pypi.org --allow files.pythonhosted.org --scratch --walltime 20 -- sh -c 'pip install --user x && python run.py'
csub submit --wait -- python check.py              # submit, wait, print output

csub status                                        # all jobs of this session, with what each used
csub wait 1234 1235 --timeout 600
csub logs 1234 --tail 50
csub kill 1234
```

Size jobs in `--cpus`, `--mem` and `--walltime`. The broker converts them into LSF slots and
picks a CPU queue from the walltime. GPU jobs name a GPU queue; `csub probe` lists them.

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

`csub.wait` never raises on a timeout; it returns with `timed_out` set and can be called
again. A refused request raises `csub.CsubError` with `code == "policy_violation"` and a
message that names the limit. A script that checkpoints and queues its own successor is
example 4 under [Using csub from a workstation that runs an agent](#4-a-training-script-that-checkpoints-and-resubmits-itself).

### MCP

```json
{"mcpServers": {"csub": {"command": "csub-mcp"}}}
```

Tools: `csub_probe`, `csub_submit`, `csub_status`, `csub_wait`, `csub_kill`, `csub_logs`.
Policy rejections come back as tool errors, so the agent can fix its request. The `csub_submit`
tool has no `mounts` or `session` field; those come from the client configuration.

## Job request

| field          | meaning                                                            |
| -------------- | ------------------------------------------------------------------ |
| `command`      | argv list, or a script body with `shell: true`                     |
| `shell`        | `true`: `command` is a script body run by `/bin/sh` (default `false`) |
| `cwd`          | working directory; must be in a read-write mount                   |
| `name`         | job name; other characters than `[A-Za-z0-9_.-]` become `_`, long names are cut; refused if it contains your user name or a component the policy forbids (`forbidden_name_tokens`) |
| `cpus`         | cores (default 1)                                                  |
| `mem_mb`       | memory in MB                                                       |
| `gpus`         | number of GPUs; needs a GPU queue                                  |
| `gpu_mem_gb`   | minimum GPU memory, on queues that mix GPU models (`gmem_allowed`) |
| `walltime_min` | hard runtime limit in minutes                                      |
| `queue`        | optional for CPU jobs, required for GPU jobs                       |
| `image`        | container image; must be allowed by the policy. Under bwrap there is no image: leave it out or give the policy's default, anything else is refused |
| `env`          | environment variables; names must be allowed by the policy. `HOME`, `PATH`, `TMPDIR`, `USER`, `LOGNAME`, `SHELL`, `CUDA_VISIBLE_DEVICES` and names starting `LSB_`, `LSF_`, `CSUB_` are always refused |
| `allow_hosts`  | hosts the job may reach over HTTP(S); default none. A name is that host only; `*.example.org` is every host under it |
| `scratch`      | private node-local scratch directory as `TMPDIR`                   |
| `agent`        | run an agent harness in the job, e.g. `claude`; see `[agents]` in the policy |
| `depends_on`   | job ids, or `{job_id, when}` with `when` = `done`, `ended`, `exit` |
| `mounts`       | `{path, mode}`; filled in by the client from `CSUB_MOUNTS`         |
| `session`      | the group `status` and `kill --all` act on; filled in by the client from `CSUB_SESSION`, else derived from the mounts |
| `lsf_extra`    | extra `bsub` flags, one per entry (`-flag` or `-flag value`); only flags the policy lists. A listed `-P` is still refused when the policy sets `project`, and `-R` with `nodes` |
| `array`        | an array job of this many elements, numbered 1 to `array`; see [Array jobs](#array-jobs) |
| `array_concurrent` | with `array`: at most this many elements running at once       |
| `nodes`        | a multi-node job on this many whole nodes; see [Multi-node jobs](#multi-node-jobs) |

The broker answers with the job id and the request as it resolved it: queue, slots, walltime,
image, mounts, hosts and an estimated maximum cost.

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
csub submit --nodes 2 --queue gpu_h200_parallel -- sh -c '     # a queue csub probe marks NODE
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
  queue adds the InfiniBand devices. See "Multi-node jobs" in the
  [agentic-sandbox README](https://github.com/JaneliaScientificComputingSystems/agentic-sandbox).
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
- **Requirements.** An agentic-sandbox checkout recent enough to have `--host-net` and `--ib`.
  Under podman every node pulls the image before any worker starts.

## Inside a job

Output goes to `<cwd>/.csub/jobs/<job_id>/stdout` and `stderr`. `HOME` is
`<cwd>/.csub/home`. With `inject_client = true` in the policy (the default) the wrapper mounts
the installed client into the sandbox, so `csub` and `import csub` work in any image that has
`python3` 3.9 or newer. The workers of a multi-node job have no broker and get no client.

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

Child jobs cannot exceed their parent; see [How a child job inherits and narrows](#how-a-child-job-inherits-and-narrows).

## How the policy and the environment work together

Two configurations meet at every request, and they belong to different sides of the sandbox
wall.

- **The policy**, `~/.config/csub/broker.toml` on the submit host, is read by the broker on
  every request. It is the ceiling: nothing a request asks for can exceed it. The agent cannot
  read or change it; it lives under your home directory, which is never mounted.
- **The client configuration**, `CSUB_*` variables or `client.toml` where the client runs, is
  the agent's own. It says how to reach a broker and what to ask for when a request leaves a
  field out. It grants nothing.

### What the policy decides

| the policy decides | with |
| --- | --- |
| which directories may be mounted, and which of them read-only | `allowed_roots`, `denied_roots`, `readonly_roots`; a home directory never is |
| which images may run, and which runs when none is named | `allowed_images`, `default_image`; `sandbox` picks podman or bwrap |
| which hosts a job may reach, and which an agent harness adds | `allowed_hosts`, `[agents]` |
| which environment variable names a request may set | `env_allow` |
| which extra `bsub` flags a request may add | `lsf_extra_allow` |
| how big, how long and how expensive one job may be, and how many may wait | `[limits]` |
| which queues exist and how memory becomes slots | `[queues.*]` |
| scratch, the container user, the client injection, billing, umask | `scratch`, `keep_id`, `inject_client`, `lsf.project`, `lsf.umask` |

A request that asks for more is refused with `policy_violation`. No resource is silently
reduced; the two things the broker changes rather than refuses are a read-write mount under a
`readonly_roots` entry, which becomes read-only, and a job name, which is sanitised. `csub
probe` shows the policy as the broker applies it to you.

### What the client environment decides

| variable (key in `client.toml`) | decides |
| --- | --- |
| `CSUB_TRANSPORT`, `CSUB_SOCKET`, `CSUB_SSH_HOST`, `CSUB_SSH_USER`, `CSUB_SSH_KEY`, `CSUB_SSH_PORT`, `CSUB_SSH_OPTS`, `CSUB_BROKER_CMD` | how the client reaches a broker: a Unix socket, a command on this host, or `csub-broker` over ssh. None of these reaches the broker |
| `CSUB_MOUNTS` (`mounts`) | the mounts every request asks for when it lists none: the sandbox's own bind mounts, or without a sandbox the directories jobs may use. Required for `submit`, and for `status` and `kill` without job ids (they derive the session from it); `probe` works without |
| `CSUB_SESSION` (`session`) | the job group `status` and `kill --all` act on; default: derived from the mounts |
| `CSUB_IMAGE` (`image`) | the image a request asks for when it names none; unset: the policy's default |
| `CSUB_CONFIG` | which `client.toml` to read (environment only) |
| `CSUB_WAIT_MAX_POLL_S` (`wait_max_poll_s`) | how often `csub wait` polls |

The working directory of a request is the client's current directory unless the request gives
`cwd`; the broker requires it to lie in a read-write mount.

### Precedence

On the client: a value given with the request (`--cwd`, `--image`, a Python keyword) beats a
`CSUB_*` variable, which beats the key in `client.toml`, which beats the built-in default. An
empty variable counts as unset. Inside a job the wrapper sets `CSUB_TRANSPORT`, `CSUB_SOCKET`,
`CSUB_MOUNTS`, `CSUB_SESSION` and `CSUB_IMAGE` to the job's own values, so a child job asks for
what its parent has unless the code inside asks for less.

On the broker: the policy is the ceiling for every request. A broker that serves a job (started
by the job's wrapper), or one you started with `--envelope-mount` and `--envelope-host`, has a
second, lower ceiling: the parent's grants or the envelope. A request must fit under both.

### What an agent can and cannot change by editing its own environment

An agent in a sandbox can set any `CSUB_*` variable, write its own `client.toml`, or point
`CSUB_CONFIG` at one. That changes the request, not the answer:

- **It can narrow its requests.** A smaller `CSUB_MOUNTS`, a read-only mode, fewer hosts, a
  different `CSUB_SESSION` (a session is bookkeeping among your own jobs, not a boundary).
- **It cannot widen them.** A mount outside the policy's roots, or outside the parent's or the
  envelope's mounts, a read-write request on a read-only mount, a host or image the policy or
  the parent does not allow, a session other than the parent's inside a job: refused. The
  ceiling comes from the policy file and from the broker's own record of the parent job, never
  from the agent's environment.
- **It cannot pre-set a child's `CSUB_*`.** The `env` field refuses `CSUB_*`, `LSB_*`, `LSF_*`,
  `HOME`, `PATH`, `TMPDIR`, `USER`, `LOGNAME`, `SHELL` and `CUDA_VISIBLE_DEVICES`; the wrapper
  sets them.
- **It cannot reach LSF another way.** Inside a sandbox there is no `bsub`, no ssh key and no
  network beyond the allowed hosts. `CSUB_TRANSPORT=local` would run a broker inside the
  sandbox, where there is no policy file and no `bsub`; `ssh` has no key to use. The only way
  out is the socket, and the process behind it applies the policy.

One arrangement has no second ceiling: a sandbox served by `csub relay`. The relay forwards
requests unchanged to the broker on the submit host, which applies the policy and only the
policy, so such an agent may ask for any directory under `allowed_roots`, not only what its
sandbox sees. Where `bsub` works, serve the sandbox with `csub-broker --serve` and an envelope
instead.

## Policy

The broker reads `~/.config/csub/broker.toml` on the submit host (another path with
`csub-broker --policy FILE`), on every request, so an edit takes effect at once. An unknown
key, a key of the wrong type, or a grant of a `bsub` flag the broker owns or that runs code
outside the sandbox, makes the broker refuse every request with `broker_misconfigured` until
fixed.

The policy for Janelia's cluster is [`deploy/broker.janelia.toml`](deploy/broker.janelia.toml).
It is the one complete example; installing it is step 2 of INSTALL.md, and on another cluster
its `[limits]` and `[queues.*]` tables are replaced with yours. The format has five tables; the
shipped file enables four and ships `[agents]` commented out.

**`[broker]`** says what jobs may use: image, mounts, hosts, environment.

```toml
default_image  = "ghcr.io/janeliascientificcomputingsystems/agentic-sandbox-lite:latest"
allowed_images = ["ghcr.io/janeliascientificcomputingsystems/agentic-sandbox-*:*"]
allowed_roots  = ["/groups/CHANGEME", "/nrs/CHANGEME"]
allowed_hosts  = ["pypi.org", "files.pythonhosted.org", "github.com", "api.anthropic.com"]
env_allow      = ["OMP_NUM_THREADS", "ANTHROPIC_*"]
```

**`[agents]`**, optional, lists per agent harness the hosts it needs. A job that asks for
`agent = "claude"` gets the harness, a throwaway copy of your settings and your credentials
file bound into its sandbox, and these hosts added to its `allow_hosts`, whether or not
`allowed_hosts` lists them: enabling a mode is the decision to allow them. Omitting the table
refuses agent jobs, which is how the file ships; uncomment the two lines to enable it. Under
podman the image must ship the harness; only bwrap binds it from `$HOME`.

```toml
# [agents]
# claude = ["api.anthropic.com", "claude.ai", "platform.claude.com"]
```

**`[limits]`** caps one request and names the two CPU queues the broker picks between.

```toml
[limits]
max_slots = 128
max_estimated_cost_usd = 200      # per request; an array's elements add up; 0 = no cap
max_pending_per_session = 100     # 0 = no cap
cpu_short_queue = "short"         # CPU jobs whose walltime fits go here ...
cpu_default_queue = "local"       # ... the others here
```

**`[queues.<name>]`** describes each LSF queue a job may name. Slots are computed as
`max(cpus, ceil(mem_mb / mem_per_slot_mb))`. A queue with `node_slots` takes multi-node jobs
and nothing else.

```toml
[queues.gpu_h100]
mem_per_slot_mb = 40960
max_walltime_min = 20160
gpu = true
slots_per_gpu = 12
gpu_price_usd_per_hour = 0.65
```

**`[lsf]`** says how the broker calls LSF: the profile to source, the project to bill, the
job's umask.

Every job gets a walltime: the one requested, else `default_cpu_walltime_min` or
`default_gpu_walltime_min`, capped by the queue. A walltime above the queue's or the policy's
maximum is refused, not shortened. `state_dir`, `sandbox_scripts_dir`, `scratch_root` and the
policy file itself must lie under your home directory or outside every allowed root, so that no
job can mount them.

### Keys

Required keys have no default. Globs are shell patterns; for images `*` does not cross `/`,
for hosts and variable names it matches anything.

| key | default | meaning |
| --- | --- | --- |
| `broker.default_image` | required | always accepted, whether or not `allowed_images` matches it; used when a request names none |
| `broker.allowed_images` | `[]` | globs; `[]` allows only the default image |
| `broker.allowed_roots` | required, non-empty | mounts must lie below one of these; `$HOME` is refused even if listed |
| `broker.denied_roots` | `[]` | and never below these |
| `broker.readonly_roots` | `[]` | a read-write mount below these becomes read-only |
| `broker.allowed_hosts` | `[]` | hostnames or globs; `*` also crosses dots. A plain name admits that host only; a job gets subdomains only by asking for `*.example.org` |
| `broker.sandbox` | `"podman"` | or `"bwrap"`: no image, no rootless podman; GPU jobs need `sandbox-run.sh --gpu` |
| `broker.sandbox_scripts_dir` | `~/.local/share/csub/agentic-sandbox/scripts` | holds `podman-run.sh` and `sandbox-run.sh` |
| `broker.state_dir` | `~/.csub` | the broker's records of your jobs; never mounted |
| `broker.scratch`, `broker.scratch_root` | `true`, `/scratch` | jobs may ask for node-local scratch, created as `<scratch_root>/<user>/csub/<job id>[.<index>]` |
| `broker.keep_id` | `true` | `podman-run.sh --keep-id`: the container user is you |
| `broker.inject_client` | `true` | mount the csub package into every job so `csub` works inside |
| `broker.env_allow` | `[]` | globs of variable names jobs may set. `HOME PATH TMPDIR USER LOGNAME SHELL CUDA_VISIBLE_DEVICES` and `LSB_* LSF_* CSUB_*` are always refused |
| `broker.lsf_extra_allow` | `[]` | `bsub` flags jobs may add: `"-R"`, or `"-R select\\[\\w+\\]"` (flag, then a regex its value must match). Flags that run a command or read a file outside the sandbox (`-E`, `-Ep`, `-L`, `-f`, `-i`, `-jsdl`, ...) and flags the broker sets (`-q`, `-n`, `-W`, `-gpu`, `-J`, `-g`, `-o`, `-e`, `-w`, `-cwd`, `-m`, ...) cannot be granted |
| `broker.forbidden_name_tokens` | `["spark", "janelia", "master", "int"]` | refused as a component of a job name; the defaults are words one site's monitoring reserves, set your own |
| `broker.max_name_len` | `64` | longer names are cut; minimum 8 |
| `agents.<mode>` | table absent: no agent jobs | `claude` or `opencode`: the hosts that harness needs |
| `limits.max_slots`, `limits.max_gpus` | `128`, `8` | per single-node job |
| `limits.max_walltime_min` | `20160` | 14 days |
| `limits.max_estimated_cost_usd` | `200` | per request; `0` = no cap |
| `limits.max_pending_per_session` | `100` | `0` = no cap |
| `limits.max_array_size` | `20000` | `0` forbids array jobs |
| `limits.max_nodes` | `4` | `0` forbids multi-node jobs |
| `limits.default_cpu_walltime_min`, `limits.default_gpu_walltime_min` | `60`, `120` | capped by the queue |
| `limits.cpu_short_queue`, `limits.cpu_default_queue` | `"short"`, `"local"` | must be CPU queues defined in `[queues]`; the short one is used when the walltime fits it |
| `limits.slot_price_usd_per_hour` | `0.05` | for the cost estimate |
| `queues.<q>.mem_per_slot_mb`, `queues.<q>.max_walltime_min` | required | |
| `queues.<q>.gpu` | `false` | GPU queue; then `slots_per_gpu` is required |
| `queues.<q>.slots_per_gpu` | | more slots than this per GPU are refused |
| `queues.<q>.gpu_price_usd_per_hour` | `0` | |
| `queues.<q>.gmem_allowed` | `false` | jobs may ask for `gpu_mem_gb` (a queue that mixes GPU models) |
| `queues.<q>.max_gpus` | unset | per job on this queue, within `limits.max_gpus` |
| `queues.<q>.node_slots`, `queues.<q>.node_gpus` | unset | one node of the queue; `node_gpus` is required with `node_slots` on a GPU queue. A queue named `*_parallel` must have `node_slots` |
| `queues.<q>.node_ib` | `false` | also bind the InfiniBand devices |
| `lsf.profile` | `/etc/profile.d/profile.lsf.sh` | sourced before `bsub`/`bjobs`/`bkill`; must be readable; `""` to skip |
| `lsf.bsub`, `lsf.bjobs`, `lsf.bkill` | the command names | |
| `lsf.timeout_s` | `120` | per LSF command |
| `lsf.norc` | `false` | `true`: run LSF commands with `bash --noprofile --norc` |
| `lsf.project` | `""` | `bsub -P`; a granted `-P` in `lsf_extra` is then refused |
| `lsf.umask` | `"022"` | the job's umask (`"002"` for group-writable output) |

### Choosing roots

`allowed_roots` are the trees jobs may mount at all; `readonly_roots` are the parts of them
that no job may write; `denied_roots` are the parts no job may see. A division that works:

```toml
allowed_roots  = ["/data/lab", "/data/ref"]
readonly_roots = ["/data/lab/raw", "/data/ref"]        # raw data, references, published models
denied_roots   = ["/data/lab/admin", "/data/lab/private"]
```

- **Project directories, read-write.** A job's working directory must be in a read-write
  mount: its output goes to `<cwd>/.csub/jobs/<id>/` and its `HOME` is `<cwd>/.csub/home`.
- **Raw data and references, read-only.** A request for `rw` under a `readonly_roots` entry
  is not refused; the mount is made read-only. So a job's `cwd` cannot be there.
- **Carve-outs, denied.** Anything under an allowed root that no job may see: other people's
  directories, credentials, administrative data. Denied wins over allowed.
- **Never home.** Your home directory, and any directory that contains it, is refused as a
  mount even if an allowed root covers it. That protects your ssh keys, the policy, the
  broker's records, the sandbox scripts and the csub installation.

A mount must name a real directory on the submit host by its canonical path (a symlink is
refused; mount the target), and no two mounts may overlap, so read-only data has to be a tree
of its own or made read-only by the policy. The client then mounts narrowly:
`CSUB_MOUNTS=/data/lab/project:rw,/data/lab/raw:ro`, not `/data/lab:rw`. `csub probe` shows
the roots a broker offers.

#### How a child job inherits and narrows

A job's wrapper starts a broker outside the sandbox and binds its socket in. That broker reads
what the parent was granted from the broker's own record and lets a child have at most that:
mounts inside the parent's mounts, no read-only mount becoming read-write, hosts the parent
could reach (a plain host covers itself, `*.example.org` every host under it), and the
parent's image and session exactly. Inside the job `CSUB_MOUNTS`, `CSUB_IMAGE` and
`CSUB_SESSION` already hold the parent's values, so a plain `csub submit` asks for the same; to
narrow, set `CSUB_MOUNTS` to a subdirectory or `:ro` before calling `csub`, or pass `mounts=`
from Python.

```
parent:  /data/lab/project:rw  /data/ref:ro        hosts: pypi.org
child:   /data/lab/project/run7:rw  /data/ref:ro   hosts: pypi.org       accepted
child:   /data/lab/project:rw  /data/ref:rw                              refused: read-only in the parent
child:   /data/lab/other:rw                                              refused: outside the parent's mounts
```

`csub probe` inside a job reports the narrowed view: the parent's mounts as `allowed_roots`,
the read-only ones as `readonly_roots`, the parent's hosts and image. Status and kill from
inside a job see only the parent's session.

#### A broker you start by hand: the envelope

A sandbox you start on a workstation has no parent job. Where `bsub` works, give the broker
the sandbox's own mounts and hosts, and it applies the same check:

```sh
csub-broker --serve "$D/sock" \
    --envelope-mount /data/lab/project:rw --envelope-mount /data/lab/raw:ro \
    --envelope-host pypi.org --envelope-host files.pythonhosted.org &
```

`--envelope-mount PATH[:ro|rw]` (default `rw`) and `--envelope-host HOST` are repeatable. List
every bind mount the sandbox has and every host you gave it. As soon as an envelope is given,
hosts not listed are refused, so with no `--envelope-host` jobs get no network; an envelope
without `--envelope-mount` admits no mount. Image and session are not bounded by an envelope;
the policy bounds them. Without envelope flags the policy is the only bound. `csub relay` cannot
add an envelope, because the checks happen on the submit host.

#### Images

`default_image` is always accepted. `allowed_images` are globs where `*` does not cross `/`, so
`ghcr.io/org/*:*` admits `ghcr.io/org/tool:1.2` and not `ghcr.io/org/sub/tool:1.2`. Images must
be registry-qualified; `localhost/...` is refused because compute nodes cannot see it.
`CSUB_IMAGE` is what the client puts in a request that names no image, and `--image` overrides
it; the broker checks the result against the policy, and in a child job against the parent's
image. Inside a job `CSUB_IMAGE` is the job's image, so children run the same one. Pick
`default_image` as the image you give agents, run the agent's own sandbox from it and set
`CSUB_IMAGE` to it, so jobs see what the agent sees. Under `sandbox = "bwrap"` there is no
image: leave it out or give the policy's default, anything else is refused.

## Client configuration

Environment variables, or the same settings in `client.toml` under the key without the
`CSUB_` prefix, in lower case (`ssh_host = "..."`, `wait_max_poll_s = 10`). The file is
`$CSUB_CONFIG` if set, else `$XDG_CONFIG_HOME/csub/client.toml`, else
`~/.config/csub/client.toml`; an unknown key in it is an error. `mounts`, `ssh_opts` and
`broker_cmd` may be TOML lists as well as strings.

| variable          | meaning                                                                               |
| ----------------- | ------------------------------------------------------------------------------------- |
| `CSUB_CONFIG`     | path of the configuration file (environment only, not a key in the file)              |
| `CSUB_TRANSPORT`  | `ssh` (default), `local` or `unix`                                                    |
| `CSUB_SOCKET`     | broker or relay socket for the `unix` transport                                       |
| `CSUB_SSH_HOST`   | submit host; required for `ssh`, there is no default                                  |
| `CSUB_SSH_USER`   | user on the submit host                                                               |
| `CSUB_SSH_KEY`    | private key (default `~/.ssh/csub_rsa4096`)                                           |
| `CSUB_SSH_PORT`   | port (default 22)                                                                     |
| `CSUB_SSH_OPTS`   | extra `ssh` options. csub always sets `IdentitiesOnly=yes` and `IdentityAgent=none`; a `ProxyJump` host that needs your agent gets `IdentityFile` or `IdentityAgent` in its `Host` stanza of `~/.ssh/config` |
| `CSUB_MOUNTS`     | the sandbox's mounts, or without a sandbox the directories jobs may use, e.g. `/data/lab/project:rw,/data/ref:ro` |
| `CSUB_SESSION`    | session name (default: derived from the mounts)                                       |
| `CSUB_IMAGE`      | default image for jobs                                                                |
| `CSUB_BROKER_CMD` | broker command for `local`; for `ssh`, the remote command if the key has no forced command |
| `CSUB_WAIT_MAX_POLL_S` | longest pause between two status polls while waiting (default 30)                 |

## Using csub from a workstation that runs an agent

Four arrangements, from the least to the most contained. Setup (key, client install, sandbox
scripts) is in [`deploy/INSTALL.md`](deploy/INSTALL.md) step 4; the commands below assume it
is done. Each example says what the agent can reach and what it cannot. Paths are examples:
replace `/data/lab/project` and `/data/lab/raw` with directories under your policy's roots.

### 1. Claude Code on a laptop, MCP server over ssh

The laptop has no `bsub` and does not mount the cluster filesystem. The client runs
`csub-broker` on the submit host through an ssh key whose forced command is the broker
(INSTALL 4.2).

```sh
python3 -m pip install --user "$HOME/csub[mcp]"         # Python 3.10 or newer
cat > ~/.config/csub/client.toml <<'EOF'
ssh_host = "submit.example.org"
ssh_key  = "~/.ssh/csub_rsa4096"
mounts   = "/data/lab/project:rw,/data/lab/raw:ro"      # cluster paths; the laptop has none
EOF
csub probe                                              # key, host and policy all work
claude mcp add --scope user csub -- csub-mcp
```

Paths in requests are the cluster's. The laptop's current directory does not exist there, so
every `csub_submit` must give `cwd` (a directory inside a read-write mount); say so in the
agent's instructions. `csub_probe`, `csub_submit`, `csub_status`, `csub_wait` and `csub_kill`
work. `csub_logs` reads the filesystem and fails, and `csub_wait` returns no output tail; output
is in `/data/lab/project/.csub/jobs/<id>/` on the cluster, and a job that writes a summary into
the project directory can be read by the next job.

The agent can reach: the broker, and through it any job the policy allows. There is no parent
job and no envelope on this path, so the mounts in `client.toml` are what it asks for, not a
limit; it may request any directory under `allowed_roots`. It cannot reach: a shell on the
submit host (the key runs only `csub-broker`), anything outside the policy, the policy itself.
The agent is not sandboxed here: it runs on the laptop with your rights there, and it can read
the key file. csub protects the cluster, not the laptop.

### 2. The same agent in a sandbox on a workstation, with `csub relay`

The workstation has no `bsub` either, but the agent now runs in an agentic-sandbox that sees
only the project directory, the csub client and one Unix socket. Outside the sandbox,
`csub relay` serves that socket and forwards each request over the ssh setup from example 1;
the key never enters the sandbox. INSTALL 4.3 installs the client into a venv under
`~/.local/share/csub` and has the podman variant; this is the bwrap version:

```bash
CSUB=~/.local/share/csub; D=$(mktemp -d /tmp/csub.XXXX)
cd /data/lab/project
export CSUB_MOUNTS="$PWD:rw,/data/lab/raw:ro"
"$CSUB"/venv/bin/csub relay "$D/sock" &                 # before CSUB_TRANSPORT is set
export CSUB_TRANSPORT=unix CSUB_SOCKET="$D/sock"
claude mcp add --scope user csub -- "$CSUB"/venv/bin/csub-mcp
"$CSUB"/agentic-sandbox/scripts/sandbox-run.sh --claude \
    --allow api.anthropic.com --allow claude.ai --allow platform.claude.com \
    --ro /data/lab/raw --ro "$D/sock" --ro "$CSUB" \
    --env CSUB_TRANSPORT --env CSUB_SOCKET --env CSUB_MOUNTS -- claude
```

Check the connection first by running `"$CSUB"/venv/bin/csub probe` in place of `claude` with
the same flags. If the workstation mounts the cluster filesystem, `csub logs` and the output
tails work. Where `bsub` works on the workstation, replace the relay line with a broker that
carries the sandbox's mounts as an envelope:

```bash
csub-broker --serve "$D/sock" --envelope-mount "$PWD:rw" --envelope-mount /data/lab/raw:ro &
```

The agent can reach: the project directory, the raw data read-only, the three hosts Claude
Code needs, and the socket. Through the socket it submits jobs within the policy. With the
relay, the sandbox's own narrowness does not bound jobs: the relay forwards unchanged, so the
agent may request another directory under `allowed_roots`. With the envelope, jobs may use
only what the sandbox sees and reach no host unless `--envelope-host` names it. It cannot
reach: the ssh key, the submit host, your home directory, the network beyond the allowed
hosts.

### 3. A Python agent loop that runs as a job

Submit the loop itself from a shell on the submit host, outside any sandbox. The job provides
the sandbox and the broker socket; the loop needs no ssh and no key.

```sh
cd /data/lab/project
CSUB_TRANSPORT=local CSUB_MOUNTS="$PWD:rw,/data/lab/raw:ro" csub submit --walltime 600 \
    --allow api.anthropic.com --env ANTHROPIC_API_KEY -- python agent_loop.py
```

This needs `api.anthropic.com` in the policy's `allowed_hosts` and a pattern in `env_allow`
that admits `ANTHROPIC_API_KEY`; the shipped policy has both. `--env` without a value passes
your shell's value on without putting it on the command line.

```python
# agent_loop.py: propose experiments, run each as a job, learn from the results
import csub


def run(params):
    r = csub.submit(
        command=["python", "experiment.py", *params],
        cpus=4,
        mem_mb=32000,
        walltime_min=55,  # fits the short CPU queue
        name="exp",
    )
    return r.job_id


history = []
while not satisfied(history):
    ids = [run(p) for p in propose(history)]
    result = csub.wait(ids, timeout_s=3600)
    while result.timed_out:  # not an error: keep waiting
        result = csub.wait(ids, timeout_s=3600)
    for entry in result.jobs:
        s = entry.status
        if s.state == "DONE":
            history.append(parse(csub.logs(s.job_id).stdout))
        elif (s.exit_reason or "").startswith("TERM_MEMLIMIT"):
            history.append(("retry with more memory", s.max_mem_mb, s.mem_limit_mb))
        else:
            history.append(("failed", s.exit_code, entry.stderr_tail))
```

Inside the job `CSUB_MOUNTS`, `CSUB_IMAGE` and `CSUB_SESSION` are the loop's own, so
`csub.submit` needs no configuration. The loop can reach: its two mounts (`raw` read-only),
`api.anthropic.com`, and the per-job broker. Its children get at most the same mounts, no hosts
unless the loop had them, the same image and session; `csub.status()` and `csub.kill()` see
only this session. It cannot have more than `max_pending_per_session` jobs pending at once; a
wide sweep is better submitted as one array job.

### 4. A training script that checkpoints and resubmits itself

A long run is a chain of jobs, each one walltime long. Each job queues its successor as soon
as it starts, with `when = "ended"` so the successor runs however this job ends (finished,
killed at the walltime, crashed), and the chain stops when a job finds the work done.

```sh
cd /data/lab/project
CSUB_TRANSPORT=local CSUB_MOUNTS="$PWD:rw,/data/lab/raw:ro" \
    csub submit --gpus 1 -q gpu_l4 --walltime 240 --name train -- python train.py
```

```python
# train.py
import sys, csub

state = load_checkpoint() or fresh_model()
if state.finished:
    sys.exit(0)  # the last link of the chain

me = csub.self_job()  # None when run outside a job
if me is not None:
    csub.submit(  # queue the successor first, so a crash does not end the chain
        command=[sys.executable, *sys.argv],
        gpus=1,
        queue="gpu_l4",
        walltime_min=me.walltime_min,
        name="train",
        depends_on=[{"job_id": me.job_id, "when": "ended"}],
    )

while not state.finished:
    train_step(state)
    if me is not None and me.seconds_left() < 300:
        save_checkpoint(state)  # the successor picks up here
        break
save_checkpoint(state)
```

The shell equivalent of the resubmission is
`csub submit --gpus 1 -q gpu_l4 --name train --walltime "$CSUB_WALLTIME_MIN" --depends-on "$CSUB_JOB_ID:ended" -- python train.py`.
`me.seconds_left()` counts from `CSUB_DEADLINE_EPOCH`, which the wrapper sets from the sandbox
start, so it is never later than LSF's own limit. A job that runs past it ends with exit code
141 and `REASON` `TERM_RUNLIMIT`; the successor still starts.

The successor is the same command in the same mounts, image and session; it cannot ask for a
mount, host or image its parent did not have. Each job has at most one job pending, so the
chain stays far below `max_pending_per_session`. To stop the chain by hand, kill the pending
successor and then the running job: killing the running job alone starts the successor,
because `ended` includes a kill.

## Requirements and installation

An LSF cluster whose compute nodes can run `bsub`, a home directory shared between the submit
host and the nodes, Python 3.9 or newer on both, rootless podman on the nodes and a checkout of
agentic-sandbox. Details and the steps: [`deploy/INSTALL.md`](deploy/INSTALL.md).

## Development

```sh
pixi install
pixi run test                 # unit, integration (fake LSF, fake sandbox), ssh end-to-end
pixi run -e py39 test-py39    # on Python 3.9
pixi run lint
```
