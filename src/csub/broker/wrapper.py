"""Render the spooled wrapper script that LSF runs on the compute node.

The wrapper runs *outside* the sandbox as the user. It must therefore never touch an
agent-chosen path: every path it writes to is derived from the broker-owned state dir and
``$LSB_JOBID``. All agent-controlled strings are ``shlex``-quoted and runtime values enter
the inner (in-sandbox) script only as positional parameters.

Wrapper-stage exit codes (so ``exit_code`` tells them apart from the command's):

  93  the per-job broker did not create its socket, or the job record never appeared
  94  could not write the script body (shell mode)
  95  could not cd into the job's cwd
  96  could not create the in-sandbox job dir / HOME, or write the injected csub launcher
  97  could not create the broker-owned job dir
  98  could not create the scratch dir

A multi-node job (``nodes``) has two scripts. The one handed to ``bsub`` is the launcher: it
runs on the first node, outside any sandbox, and starts ``worker.sh`` once on every node with
``blaunch``. ``worker.sh`` starts the sandbox on its node. The launcher's own exit codes:

  91  LSF gave the job a different number of nodes than it asked for, or no head address/port
  92  worker.sh never appeared (the broker writes it next to the job record)

A job ended by a signal records the conventional code instead: 130 (INT), 141 (USR2), 143
(TERM), whichever arrives first; ``bkill`` sends INT first (130) and walltime expiry USR2
first (141). ``exit_code`` is written only
once the sandbox was actually launched; a wrapper-stage failure before that leaves no file.
"""

from __future__ import annotations

import os
import shlex

from csub import __version__
from csub.broker.policy import SANDBOX_SCRIPTS
from csub.broker.resolve import ResolvedJob
from csub.broker.state import REQUEST_NAME, WORKER_NAME

SOCKET_NAME = "csub.sock"
EXIT_NODES = 91
EXIT_NO_WORKER = 92
EXIT_NO_BROKER = 93
EXIT_SCRIPT_WRITE = 94
EXIT_CD = 95
EXIT_INNER_MKDIR = 96
EXIT_JOB_DIR = 97
EXIT_SCRATCH = 98

q = shlex.quote


def mounts_env_value(job: ResolvedJob) -> str:
    return ",".join(f"{m.path}:{m.mode}" for m in job.mounts)


def render_inner(job: ResolvedJob, *, client_src: str | None = None, umask: str = "022") -> str:
    """The /bin/sh script executed inside the sandbox.

    Positional parameters: $1 LSB_JOBID, $2 CUDA_VISIBLE_DEVICES (maybe empty), $3 scratch
    dir (maybe empty), $4 LSB_DJOB_NUMPROC (maybe empty), $5 wrapper start epoch, $6 socket,
    $7 the element's index (array jobs) or the node's index (multi-node jobs), $8 and $9
    the head node's address and port (multi-node jobs).

    ``client_src`` is the directory of the installed ``csub`` package, bind-mounted read-only
    by the wrapper so that any image gets `csub` / `import csub` (needs a python3 inside).
    """
    cwd = q(job.cwd)
    lines = [
        "set -u",
        # The broker runs under umask 077 for its own state and LSF hands the submitting
        # process's umask to the job; without this every file a job writes is owner-only.
        f"umask {umask}",
        f"export HOME={cwd}/.csub/home",
        # An array job: one directory per element under the job's.
        f'J={cwd}/.csub/jobs/"$1"' + ('/"$7"' if job.array or job.nodes else ""),
        f'export USER={q(job.user)} LOGNAME={q(job.user)} LSB_JOBID="$1"',
        # A worker of a multi-node job has no broker: it cannot submit jobs.
        'export CSUB_JOB_ID="$1"'
        if job.nodes
        else 'export CSUB_TRANSPORT=unix CSUB_SOCKET="$6" CSUB_JOB_ID="$1"',
        f"export CSUB_SESSION={q(job.session)} CSUB_IMAGE={q(job.image)}",
        f"export CSUB_MOUNTS={q(mounts_env_value(job))}",
        f"export CSUB_WALLTIME_MIN={job.walltime_min} "
        f"CSUB_DEADLINE_EPOCH=$(($5 + {job.walltime_min * 60}))",
        '[ -n "$2" ] && export CUDA_VISIBLE_DEVICES="$2"',
        '[ -n "$3" ] && export TMPDIR="$3"',
        '[ -n "$4" ] && export LSB_DJOB_NUMPROC="$4"',
    ]
    if job.array:
        lines.append(f'export CSUB_ARRAY_INDEX="$7" LSB_JOBINDEX="$7" CSUB_ARRAY_SIZE={job.array}')
    if job.nodes:
        lines.append(
            f'export CSUB_NODES={job.nodes} CSUB_NODE_INDEX="$7" '
            'CSUB_HEAD_ADDR="$8" CSUB_HEAD_PORT="$9"'
        )
    for key in sorted(job.env):
        lines.append(f"export {key}={q(job.env[key])}")
    lines += [
        f'mkdir -p "$J" "$HOME" || exit {EXIT_INNER_MKDIR}',
    ]
    if client_src and not job.nodes:
        lines += [
            f"export PYTHONPATH={q(os.path.dirname(client_src))}${{PYTHONPATH:+:$PYTHONPATH}}",
            "mkdir -p \"$J/bin\" && printf '%s\\n' '#!/bin/sh' 'exec python3 -m csub.cli \"$@\"' "
            '>"$J/bin/csub" && chmod u+x "$J/bin/csub" || exit ' + str(EXIT_INNER_MKDIR),
            'export PATH="$J/bin:$PATH"',
        ]
    lines.append(f"cd {cwd} || exit {EXIT_CD}")
    if job.shell:
        assert isinstance(job.command, str)
        lines += [
            f'printf \'%s\' {q(job.command)} >"$J/script" && chmod u+x "$J/script" '
            f"|| exit {EXIT_SCRIPT_WRITE}",
            'exec "$J/script" >"$J/stdout" 2>"$J/stderr"',
        ]
    else:
        assert isinstance(job.command, tuple)
        lines.append(f'exec {shlex.join(job.command)} >"$J/stdout" 2>"$J/stderr"')
    return "\n".join(lines) + "\n"


def _allow_flags(hosts: tuple[str, ...]) -> list[str]:
    """podman-run.sh takes one --allow per host. Isolated so a flag-shape change is one line."""
    return [f"--allow {q(h)}" for h in hosts]


def _run_dir(job: ResolvedJob) -> str:
    """The shell variable naming the directory of this run's socket and exit_code. An ordinary
    job uses its record directory; an array job runs its elements at once, so each gets
    jobs/<id>/<index>/ ($RUN_DIR) and the record stays in jobs/<id>/ ($JOB_DIR)."""
    return "$RUN_DIR" if job.array or job.nodes else "$JOB_DIR"


def _network_flags(job: ResolvedJob) -> list[str]:
    """A worker of a multi-node job is on the node's own network, so that the job's nodes
    reach each other; on an InfiniBand queue it gets the devices as well."""
    return ["--host-net"] + (["--ib"] if job.node_ib else [])


def sandbox_run_line(
    job: ResolvedJob, *, scripts_dir: str, inner: str, client_src: str | None = None
) -> str:
    """The podman-run.sh / sandbox-run.sh invocation as shell text, one flag per line.

    Some arguments are deliberately shell expressions ("$SCRATCH", "$JOB_DIR/...") that the
    wrapper expands at run time; everything agent-controlled is quoted. bwrap (sandbox-run.sh)
    takes the same flags minus image and identity, which only mean something to podman;
    `--gpu` goes to both (sandbox-run.sh binds only the job's allocated GPUs, and refuses if
    there are none).
    """
    podman = job.sandbox == "podman"
    run_dir = _run_dir(job)
    segments = [q(os.path.join(scripts_dir, SANDBOX_SCRIPTS[job.sandbox]))]
    if podman and job.keep_id:
        segments.append("--keep-id")
    if podman:
        segments.append(f"--image {q(job.image)}")
    for m in job.mounts:
        segments.append(f"--{m.mode} {q(m.path)}")
    if job.scratch:
        segments.append('--rw "$SCRATCH"')
    if not job.nodes:
        segments.append(f'--ro "{run_dir}/{SOCKET_NAME}"')
        if client_src:
            segments.append(f"--ro {q(client_src)}")
    if job.gpus:
        segments.append("--gpu")
    if job.nodes:
        segments += _network_flags(job)
    if job.agent:
        segments.append(f"--{job.agent}")  # the launcher binds its CLI, config copy, credentials
    segments += _allow_flags(job.allow_hosts)
    if job.nodes:
        tail = '"$(date +%s)" "" "$1" "$2" "$3"'
    else:
        tail = f'"$(date +%s)" "{run_dir}/{SOCKET_NAME}"' + (
            ' "$LSB_JOBINDEX"' if job.array else ""
        )
    # Under blaunch LSB_DJOB_NUMPROC counts the slots of the whole job; a worker has its node's.
    numproc = f'"{job.node_slots}"' if job.nodes else '"${LSB_DJOB_NUMPROC:-}"'
    segments.append(
        f"-- /bin/sh -c {q(inner)} csub-job "
        f'"$LSB_JOBID" "${{CUDA_VISIBLE_DEVICES:-}}" "$SCRATCH" {numproc} ' + tail
    )
    return " \\\n    ".join(segments)


def render_wrapper(
    job: ResolvedJob,
    *,
    state_dir: str,
    scripts_dir: str,
    broker_cmd: str,
    home: str,
    client_src: str | None = None,
    record_timeout_s: int = 120,
    umask: str = "022",
) -> str:
    """The script handed to ``bsub`` on stdin. ``broker_cmd`` is already shell-quoted.

    ``home`` is the user's real home: with ``bsub -env none`` nothing sets it, and
    podman-run.sh (``set -u``) reads ``$HOME`` and ``$USER``. The inner script overrides
    HOME for the job itself. ``record_timeout_s`` is the broker's bsub timeout: the longest the
    job record can lag behind dispatch. ``umask`` is ``lsf.umask`` from the policy.
    """
    if job.nodes:
        return render_launcher(
            job, state_dir=state_dir, home=home, record_timeout_s=record_timeout_s
        )
    inner = render_inner(job, client_src=client_src, umask=umask)
    run_dir = _run_dir(job)
    lines = [
        "#!/bin/sh",
        f"# generated by csub-broker {__version__} for job {job.job_name}; do not edit",
        f"export PATH=/usr/local/bin:/usr/bin:/bin USER={q(job.user)} HOME={q(home)}",
        f'JOB_DIR={q(state_dir)}/jobs/"$LSB_JOBID"',
    ]
    if job.array:
        lines.append('RUN_DIR="$JOB_DIR"/"$LSB_JOBINDEX"')
    lines += [
        f'mkdir -p "{run_dir}" && cd "{run_dir}" || exit {EXIT_JOB_DIR}',
        "SCRATCH=''",
    ]
    if job.scratch:
        scratch_base = os.path.join(job.scratch_root, job.user, "csub")
        scratch_name = '"$LSB_JOBID"' + ('."$LSB_JOBINDEX"' if job.array else "")
        lines.append(
            f'SCRATCH={q(scratch_base)}/{scratch_name}; mkdir -p "$SCRATCH" || exit {EXIT_SCRATCH}'
        )
    lines += [
        f'{broker_cmd} --serve "{run_dir}/{SOCKET_NAME}" --parent "$JOB_DIR" &',
        "BROKER_PID=$!",
        # Everything that must happen at the end happens in ONE EXIT handler, and the fatal
        # signals LSF sends (bkill: INT then TERM; walltime: USR2 then TERM, then KILL) are
        # routed through it: sh runs no EXIT trap on an untrapped signal, so without these a
        # killed job left the broker running until LSF swept the process group, left the
        # scratch dir, and wrote no exit_code (status then showed UNKNOWN once bjobs forgot
        # it). rc stays empty until the sandbox was launched or a signal arrived, so a
        # wrapper-stage failure still records nothing, as before.
        "rc=''",
        "finish() {",
        '    kill "$BROKER_PID" 2>/dev/null; wait "$BROKER_PID" 2>/dev/null',
        '    [ -n "$SCRATCH" ] && rm -rf "$SCRATCH"',
        f'    [ -n "$rc" ] && echo "$rc" > "{run_dir}/exit_code"',
        "}",
        "trap finish EXIT",
        "trap 'rc=143; exit 143' TERM",
        "trap 'rc=130; exit 130' INT",
        "trap 'rc=141; exit 141' USR2",
        f'i=0; while [ ! -S "{run_dir}/{SOCKET_NAME}" ]; do '
        f'i=$((i + 1)); [ "$i" -gt 100 ] && exit {EXIT_NO_BROKER}; sleep 0.1; done',
        # request.json is moved into $JOB_DIR once bsub has returned the job id, which can be
        # after dispatch; the broker needs it to confine child jobs. Allow as long as bsub may take.
        f'i=0; while [ ! -f "$JOB_DIR/{REQUEST_NAME}" ]; do i=$((i + 1)); '
        f'[ "$i" -gt {record_timeout_s * 10} ] && exit {EXIT_NO_BROKER}; sleep 0.1; done',
    ]
    if job.sandbox == "bwrap":
        # sandbox-run.sh binds $PWD read-write; that must be the job's cwd, never $JOB_DIR.
        lines.append(f"cd {q(job.cwd)} || exit {EXIT_CD}")
    lines += [
        sandbox_run_line(job, scripts_dir=scripts_dir, inner=inner, client_src=client_src),
        "rc=$?",
        'exit "$rc"',
    ]
    return "\n".join(lines) + "\n"


_PORT_PY = (
    'import socket; s = socket.socket(); s.bind(("0.0.0.0", 0)); '
    "print(s.getsockname()[1]); s.close()"
)


def render_launcher(
    job: ResolvedJob, *, state_dir: str, home: str, record_timeout_s: int = 120
) -> str:
    """The script handed to ``bsub`` for a multi-node job. It runs on the job's first node,
    outside any sandbox, and starts ``worker.sh`` (see render_worker) on every node.

    It touches no agent-chosen path and passes the workers only values it worked out itself:
    the node's index, the head's address and a port. The job's exit code is that of the first
    worker to fail, and the other workers are stopped then.
    """
    assert job.nodes
    lines = [
        "#!/bin/sh",
        f"# generated by csub-broker {__version__} for job {job.job_name}; do not edit",
        f"export PATH=/usr/local/bin:/usr/bin:/bin USER={q(job.user)} HOME={q(home)}",
        f'JOB_DIR={q(state_dir)}/jobs/"$LSB_JOBID"',
        f'mkdir -p "$JOB_DIR" && cd "$JOB_DIR" || exit {EXIT_JOB_DIR}',
        # As in an ordinary job: one EXIT handler, and LSF's fatal signals go through it. LSF
        # signals the tasks on the other nodes itself.
        "rc=''",
        'finish() { [ -n "$rc" ] && echo "$rc" > "$JOB_DIR/exit_code"; }',
        "trap finish EXIT",
        "trap 'rc=143; exit 143' TERM",
        "trap 'rc=130; exit 130' INT",
        "trap 'rc=141; exit 141' USR2",
        # worker.sh is moved into $JOB_DIR once bsub has returned the job id, which can be
        # after dispatch.
        f'i=0; while [ ! -f "$JOB_DIR/{WORKER_NAME}" ]; do i=$((i + 1)); '
        f'[ "$i" -gt {record_timeout_s * 10} ] && exit {EXIT_NO_WORKER}; sleep 0.1; done',
        # One line per node, in LSF's order; the first is the head.
        "HOSTS=$(awk '!seen[$1]++ {print $1}' \"$LSB_DJOB_HOSTFILE\")",
        'N=$(echo "$HOSTS" | grep -c .)',
        f'[ "$N" -eq {job.nodes} ] || {{ '
        f'echo "csub: LSF gave this job $N node(s), not {job.nodes}" >&2; exit {EXIT_NODES}; }}',
        'HEAD=$(echo "$HOSTS" | head -1)',
        "ADDR=$(getent ahostsv4 \"$HEAD\" | awk 'NR==1 {print $1}')",
        f"PORT=$(python3 -c {q(_PORT_PY)})",
        f'[ -n "$ADDR" ] && [ -n "$PORT" ] || {{ '
        f'echo "csub: no address or free port for the head node $HEAD" >&2; exit {EXIT_NODES}; }}',
        'BLAUNCH="${LSF_BINDIR:+$LSF_BINDIR/}blaunch"',
    ]
    if job.sandbox == "podman":
        # Every node keeps its own image store. A node that still has to pull starts its worker
        # minutes after the others, which have given up on it by then: pull everywhere first.
        lines += [
            "for h in $HOSTS; do",
            f'    "$BLAUNCH" -z "$h" podman --events-backend=none pull -q {q(job.image)} '
            '>"$JOB_DIR/pull.$h.log" 2>&1 &',
            "done",
            "wait",
        ]
    lines += [
        "i=0; pids=''",
        "for h in $HOSTS; do",
        "    i=$((i + 1))",
        f'    "$BLAUNCH" -z "$h" /bin/sh "$JOB_DIR/{WORKER_NAME}" "$i" "$ADDR" "$PORT" '
        '"$LSB_JOBID" &',
        '    pids="$pids $!"',
        "done",
        # The job's exit code is that of the first worker to fail. The other workers are
        # stopped then: one that waits for a node that never came up (a head waiting for its
        # peers) would otherwise hold the nodes until the walltime.
        "rc=0",
        'while [ -n "$pids" ]; do',
        "    left=''",
        "    for p in $pids; do",
        '        if kill -0 "$p" 2>/dev/null; then left="$left $p"; continue; fi',
        '        wait "$p"; r=$?; [ "$rc" -eq 0 ] && rc=$r',
        "    done",
        '    pids="$left"',
        '    if [ "$rc" -ne 0 ] && [ -n "$pids" ]; then',
        # LSF keeps a job running while a task is left, whatever becomes of this script, so
        # the job is ended through LSF, with the exit code recorded first.
        """        trap 'exit "$rc"' TERM INT USR2""",
        '        echo "$rc" > "$JOB_DIR/exit_code"',
        '        "${LSF_BINDIR:+$LSF_BINDIR/}bkill" "$LSB_JOBID" >/dev/null 2>&1',
        # (waited for in the background: a trap does not run while a foreground command does)
        "        sleep 60 & wait $!; kill $pids 2>/dev/null; break",
        "    fi",
        '    [ -n "$pids" ] && sleep 1',
        "done",
        # blaunch's status is the worker's; the recorded codes cover a blaunch that lost it.
        f'i=0; while [ "$rc" -eq 0 ] && [ "$i" -lt {job.nodes} ]; do i=$((i + 1)); '
        'r=$(cat "$JOB_DIR/$i/exit_code" 2>/dev/null); '
        '[ -n "$r" ] && [ "$r" -ne 0 ] && rc=$r; done',
        'exit "$rc"',
    ]
    return "\n".join(lines) + "\n"


def render_worker(
    job: ResolvedJob, *, state_dir: str, scripts_dir: str, home: str, umask: str = "022"
) -> str:
    """``worker.sh`` of a multi-node job: started by the launcher on each node with
    ``$1`` the node's index, ``$2`` the head's address, ``$3`` the head's port and ``$4`` the
    job id. Like the wrapper of an ordinary job it runs outside the sandbox as the user and
    touches only broker-owned paths. It has no broker of its own.
    """
    assert job.nodes
    inner = render_inner(job, umask=umask)
    lines = [
        "#!/bin/sh",
        f"# generated by csub-broker {__version__} for job {job.job_name}; do not edit",
        f"export PATH=/usr/local/bin:/usr/bin:/bin USER={q(job.user)} HOME={q(home)}",
        'case "$1$3$4" in *[!0-9]*|"") exit 2 ;; esac',
        # blaunch starts the task with the job's LSF environment; the id is passed as well so
        # that nothing here depends on it.
        'LSB_JOBID="$4"; export LSB_JOBID',
        f'JOB_DIR={q(state_dir)}/jobs/"$LSB_JOBID"',
        'RUN_DIR="$JOB_DIR"/"$1"',
        f'mkdir -p "$RUN_DIR" && cd "$RUN_DIR" || exit {EXIT_JOB_DIR}',
        "SCRATCH=''",
    ]
    if job.scratch:
        scratch_base = os.path.join(job.scratch_root, job.user, "csub")
        lines.append(
            f'SCRATCH={q(scratch_base)}/"$LSB_JOBID"."$1"; '
            f'mkdir -p "$SCRATCH" || exit {EXIT_SCRATCH}'
        )
    lines += [
        "rc=''",
        "finish() {",
        '    [ -n "$SCRATCH" ] && rm -rf "$SCRATCH"',
        '    [ -n "$rc" ] && echo "$rc" > "$RUN_DIR/exit_code"',
        "}",
        "trap finish EXIT",
        "trap 'rc=143; exit 143' TERM",
        "trap 'rc=130; exit 130' INT",
        "trap 'rc=141; exit 141' USR2",
    ]
    if job.sandbox == "bwrap":
        lines.append(f"cd {q(job.cwd)} || exit {EXIT_CD}")
    lines += [
        sandbox_run_line(job, scripts_dir=scripts_dir, inner=inner),
        "rc=$?",
        'exit "$rc"',
    ]
    return "\n".join(lines) + "\n"
