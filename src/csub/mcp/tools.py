"""Tool definitions: schema (from protocol.py), agent-steering description, handler."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from csub.client.api import Client
from csub.protocol import (
    KILL_ARGS_SCHEMA,
    LOGS_ARGS_SCHEMA,
    PROBE_ARGS_SCHEMA,
    STATUS_ARGS_SCHEMA,
    WAIT_ARGS_SCHEMA,
    CsubError,
    JobSpec,
    jobspec_schema,
)

INSTRUCTIONS = """\
csub submits jobs to the LSF compute cluster. Every job runs in a sandbox with your bind
mounts at the same paths and no network unless allow_hosts says otherwise; its image is
CSUB_IMAGE if set (inside a csub job: that job's image), else the policy default.
Workflow: csub_probe once (queues, limits, prices) -> csub_submit -> csub_wait -> csub_logs.
Size jobs in cpus / mem_mb / walltime_min; the broker turns that into LSF slots and picks
the queue. Job output is in <cwd>/.csub/jobs/<job_id>/{stdout,stderr}; where the cluster
filesystem is mounted you can read it directly too.
"""


@dataclass(frozen=True)
class ToolDef:
    name: str
    description: str
    input_schema: dict[str, Any]
    handler: Callable[[Client, dict[str, Any]], dict[str, Any]]
    read_only: bool = False
    destructive: bool = False
    idempotent: bool = False


def _probe(client: Client, args: dict[str, Any]) -> dict[str, Any]:
    return client.probe().to_dict()


def _submit(client: Client, args: dict[str, Any]) -> dict[str, Any]:
    return client.submit(JobSpec.from_dict(args)).to_dict()


def _status(client: Client, args: dict[str, Any]) -> dict[str, Any]:
    return {"jobs": [s.to_dict() for s in client.status(args.get("job_ids"))]}


def _wait(client: Client, args: dict[str, Any]) -> dict[str, Any]:
    return client.wait(
        args["job_ids"],
        timeout_s=args.get("timeout_s", 600),
        tail_lines=args.get("tail_lines", 50),
    ).to_dict()


def _kill(client: Client, args: dict[str, Any]) -> dict[str, Any]:
    ids = args.get("job_ids")
    if bool(ids) == bool(args.get("all")):
        raise CsubError("invalid_request", "give job_ids or all=true (not both)")
    return client.kill(ids or None).to_dict()


def _logs(client: Client, args: dict[str, Any]) -> dict[str, Any]:
    element = {"index": args["index"]} if args.get("index") else {}
    lg = client.logs(
        args["job_id"],
        stream=args.get("stream", "both"),
        tail=args.get("tail_lines", 200),
        **element,
    )
    return {"job_id": lg.job_id, "job_dir": lg.job_dir, "stdout": lg.stdout, "stderr": lg.stderr}


TOOLS: dict[str, ToolDef] = {
    t.name: t
    for t in [
        ToolDef(
            "csub_probe",
            "Call this first. Returns what the cluster broker allows: queues with memory per "
            "slot, slots per GPU, maximum walltime and GPU prices; limits (slots, GPUs, cost cap); "
            "the default and allowed container images; hosts that may be reached from a job.",
            PROBE_ARGS_SCHEMA,
            _probe,
            read_only=True,
            idempotent=True,
        ),
        ToolDef(
            "csub_submit",
            "Submit a job that runs the given command inside the cluster sandbox (same image and "
            "paths as here). Size it in cpus, mem_mb and walltime_min - never in slots or bsub "
            "flags; the broker converts memory into slot-sized chunks and picks the queue. Prefer "
            "walltime_min <= 60: those jobs schedule fastest and cost least; failed jobs are still "
            "billed. GPU jobs must set gpus >= 1 and a queue csub_probe marks gpu (at Janelia, "
            "for example, gpu_short for <= 1 h). There is no network unless allow_hosts lists "
            "hosts from probe.allowed_hosts. "
            "Returns the job_id and the resolved request including estimated_max_cost_usd. "
            "Output appears in <cwd>/.csub/jobs/<job_id>/{stdout,stderr}. From inside a job you "
            "can submit further jobs within this job's mounts, hosts and image; depends_on with "
            "when='ended' lets a job queue its successor. For many runs of one command use "
            "array=N instead of N submissions: one job_id, CSUB_ARRAY_INDEX = 1..N in each "
            "element, output in <cwd>/.csub/jobs/<job_id>/<index>/. For work that spans nodes "
            "(torchrun, Ray) use nodes=N with a queue that has node_slots in csub_probe: the "
            "command runs once on every node with CSUB_NODE_INDEX, CSUB_NODES, CSUB_HEAD_ADDR "
            "and CSUB_HEAD_PORT set, and the nodes reach each other.",
            jobspec_schema(exclude=("mounts", "session")),
            _submit,
        ),
        ToolDef(
            "csub_status",
            "States of jobs (PEND, RUN, DONE, EXIT with exit_code, SUSP, UNKNOWN). Omit job_ids "
            "for every job of this session. Prefer csub_wait over polling this. Each entry also "
            "says what the job used: cpu_time_s, run_time_s, max_mem_mb, avg_mem_mb, and "
            "mem_limit_mb (what it was given). Use them to size the next job. exit_reason is LSF's "
            "own reason when LSF ended the job (TERM_MEMLIMIT: more memory than it was given; "
            "TERM_RUNLIMIT: past its walltime; TERM_OWNER: killed), null when the job ended by "
            "itself. pend_reason is LSF's reason why a PEND job waits, pend_time_s how long a job "
            "has waited (or waited before it started), start_time when it started, and "
            "time_left_s what is left of a RUN job's walltime. For an array job "
            "max_mem_mb and run_time_s are the highest of any element and cpu_time_s is the total.",
            STATUS_ARGS_SCHEMA,
            _status,
            read_only=True,
        ),
        ToolDef(
            "csub_wait",
            "Block until the given jobs finish (or timeout_s passes), then return their final "
            "states plus the last lines of stdout/stderr. On timeout returns timed_out=true (not "
            "an error): call again if you want to keep waiting.",
            WAIT_ARGS_SCHEMA,
            _wait,
            read_only=True,
            idempotent=True,
        ),
        ToolDef(
            "csub_kill",
            "Kill running or pending jobs by id, or all jobs of this session with all=true.",
            KILL_ARGS_SCHEMA,
            _kill,
            destructive=True,
        ),
        ToolDef(
            "csub_logs",
            "Read a job's stdout/stderr (last tail_lines lines) from the shared filesystem. For "
            "an array job give index, the element to read; for a multi-node job, the node.",
            LOGS_ARGS_SCHEMA,
            _logs,
            read_only=True,
            idempotent=True,
        ),
    ]
}
