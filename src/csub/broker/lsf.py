"""Run and parse LSF's command line tools. Standard library only.

Everything LSF-specific about *output formats* lives here so the rest of the broker deals
in plain data. When the policy names an LSF profile (the default does), commands run through a
bash wrapper that sources it first (a forced SSH command has no login environment); with an
empty ``profile`` the tool is executed directly.
"""

from __future__ import annotations

import re
import shlex
import subprocess
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta

from csub.broker.policy import LsfConfig
from csub.protocol import CsubError

BSUB_SUBMITTED_RE = re.compile(r"Job <(\d+)> is submitted to (?:default )?queue <([^>]+)>\.")
BSUB_BILLING_RE = re.compile(r"This job will be billed to (\S+)")
BJOBS_FIELDS = (
    "jobid", "jobindex", "stat", "exit_code", "queue", "exec_host", "job_name",
    "cpu_used", "max_mem", "avg_mem", "run_time", "memlimit",
    "pend_time", "start_time", "time_left",
    # The two reasons must stay last, in this order. Each is a sentence, and bjobs() splits a
    # row at most len(BJOBS_FIELDS) - 2 times, so a "|" in a sentence cannot shift the other
    # fields. _split_reasons() then tells the two apart.
    "pend_reason", "exit_reason",
)  # fmt: skip
BJOBS_NOT_FOUND_RE = re.compile(r"(No (unfinished |matching |)job|is not found|No job group)", re.I)
# An element of an array job is named <id[index]>; a kill of a whole array is answered on
# stderr with "Operation is in progress" (the elements end one by one). LSF 10.1.
BKILL_TERMINATED_RE = re.compile(r"Job <(\d+)(?:\[\d+\])?> is being terminated")
BKILL_IN_PROGRESS_RE = re.compile(r"Job <(\d+)(?:\[\d+\])?>: Operation is in progress")
BKILL_FINISHED_RE = re.compile(r"Job <(\d+)(?:\[\d+\])?>: Job has already finished")
BKILL_NOT_FOUND_RE = re.compile(r"Job <(\d+)(?:\[\d+\])?>: No matching job found")

# What a job used, as bjobs -o prints it: "0.7 second(s)", "311 Mbytes", "6.8 Gbytes", "15 G";
# "-" where LSF has no figure (yet). LSF's job summary in lsf.out says "1.09 sec.", "47 MB".
_AMOUNT_RE = re.compile(r"^\s*([0-9]+(?:\.[0-9]+)?)\s*([A-Za-z]*)")
_MB_PER_UNIT = {"K": 1 / 1024, "M": 1.0, "G": 1024.0, "T": 1024.0 * 1024}
_MEM_UNIT_RE = re.compile(r"^([KMGT])(B|bytes)?$", re.I)


def parse_seconds(text: str | None) -> float | None:
    """'33 second(s)' or '1.09 sec.' -> seconds; None for '-' or anything else."""
    m = _AMOUNT_RE.match(text or "")
    return float(m.group(1)) if m and m.group(2).lower().startswith("sec") else None


def parse_mb(text: str | None) -> float | None:
    """'311 Mbytes', '6.8 Gbytes', '15 G' or '47 MB' -> megabytes; None for '-'."""
    m = _AMOUNT_RE.match(text or "")
    unit = _MEM_UNIT_RE.match(m.group(2)) if m else None
    if not unit:
        return None
    return round(float(m.group(1)) * _MB_PER_UNIT[unit.group(1).upper()], 1)


# How long a running job has left, as bjobs -o prints it: hours and minutes, then how LSF
# knows ("L" from the run limit, "E" from an estimate): "158:37 L", "0:5 E".
_TIME_LEFT_RE = re.compile(r"^\s*(\d+):(\d+)(?:\s+[A-Z])?\s*$")
# When a job started: "Dec  6 23:33:57 2026" where the cluster shows the year
# (LSB_DISPLAY_YEAR), "Dec  6 23:33" where it does not.
_START_TIME_FORMATS = ("%b %d %H:%M:%S %Y", "%b %d %H:%M %Y", "%b %d %H:%M:%S", "%b %d %H:%M")


def parse_time_left(text: str | None) -> float | None:
    """'158:37 L' -> seconds; None for '-' or anything else."""
    m = _TIME_LEFT_RE.match(text or "")
    return float(int(m.group(1)) * 3600 + int(m.group(2)) * 60) if m else None


def parse_start_time(text: str | None, *, now: datetime | None = None) -> str | None:
    """'Dec  6 23:33:57 2026' -> '2026-12-06T23:33:57-05:00': LSF prints the submit host's
    local time, and the offset from UTC that host has at that time is added. None for '-' or
    anything else. Without a year in LSF's output it is this year, or last year when that
    would put the start in the future."""
    words = (text or "").split()
    if words and len(words[-1]) == 1 and words[-1].isalpha():
        words.pop()  # a flag such as "L" or "E"
    now = now or datetime.now()
    for fmt in _START_TIME_FORMATS:
        try:
            if "%Y" in fmt:
                t = datetime.strptime(" ".join(words), fmt)
            else:
                # The year goes in before parsing: Feb 29 does not parse without one.
                t = datetime.strptime(f"{' '.join(words)} {now.year}", fmt + " %Y")
                if t > now + timedelta(days=1):
                    t = t.replace(year=now.year - 1)
        except ValueError:
            continue
        return t.astimezone().isoformat(timespec="seconds")
    return None


def parse_pend_reason(text: str | None) -> str | None:
    """Why a job waits, as LSF words it: 'Job slot limit reached: 5 hosts;' -> the same
    without the closing ';'. None for '-' or nothing."""
    reason = (text or "").strip().rstrip(";").strip()
    return reason if reason and reason != "-" else None


def _split_reasons(stat: str, tail: str) -> tuple[str, str]:
    """The end of a bjobs row, "<pend_reason>|<exit_reason>", as its two fields. A job is
    never waiting and ended at once, so one of the two is always "-": for a pending job the
    last "|" is the divide, whatever the pending reason holds. For any other job LSF still
    prints an old pending reason, which is not used; its exit reason starts at "|TERM_"."""
    if stat == "PEND":
        return tail.rpartition("|")[0], "-"
    _, found, rest = tail.partition("|TERM_")
    if found:
        return "-", "TERM_" + rest
    return "-", tail.rpartition("|")[2]


_SUMMARY_FIELDS = {
    "CPU time": ("cpu_time_s", parse_seconds),
    "Max Memory": ("max_mem_mb", parse_mb),
    "Average Memory": ("avg_mem_mb", parse_mb),
    "Total Requested Memory": ("mem_limit_mb", parse_mb),
    "Run time": ("run_time_s", parse_seconds),
}


def parse_usage_summary(text: str) -> dict[str, float | None]:
    """The figures of LSF's "Resource usage summary" at the end of a job's output file. Only
    lines after that heading count, so nothing the job itself printed can pass for a figure."""
    out: dict[str, float | None] = {name: None for name, _ in _SUMMARY_FIELDS.values()}
    _, found, summary = text.rpartition("Resource usage summary:")
    if not found:
        return out
    for line in summary.splitlines():
        label, sep, value = line.partition(" :")
        field = _SUMMARY_FIELDS.get(label.strip())
        if sep and field:
            out[field[0]] = field[1](value)
    return out


# Why LSF ended a job, as LSF writes it: "TERM_MEMLIMIT: job killed after reaching LSF memory
# usage limit". bjobs prints it without the full stop that the job's output file ends it with.
_EXIT_REASON_RE = re.compile(r"^(TERM_[A-Z_]+: .+?)\.?$")


def parse_exit_reason(text: str) -> str | None:
    """Why LSF ended the job, from the job's output file: the line LSF writes directly above its
    "Exited with ..." verdict, which is the last thing before its usage summary. Only that line
    counts, so nothing the job printed or was called can pass for a reason. None when LSF gave
    none: the job ended by itself."""
    report, found, _ = text.rpartition("Resource usage summary:")
    lines = [line.strip() for line in report.splitlines() if line.strip()]
    if not found or len(lines) < 2 or not lines[-1].startswith("Exited"):
        return None
    m = _EXIT_REASON_RE.match(lines[-2])
    return m.group(1) if m else None


STATE_MAP = {
    "PEND": "PEND",
    "RUN": "RUN",
    "DONE": "DONE",
    "EXIT": "EXIT",
    "PSUSP": "SUSP",
    "USUSP": "SUSP",
    "SSUSP": "SUSP",
}


class LsfError(CsubError):
    def __init__(self, message: str):
        super().__init__("lsf_error", message)


@dataclass(frozen=True)
class BsubResult:
    job_id: str
    queue: str
    billing_group: str | None
    raw_stdout: str


@dataclass(frozen=True)
class BjobsRow:
    job_id: str
    stat: str  # raw LSF state
    exit_code: int | None
    queue: str | None
    exec_host: str | None
    job_name: str | None
    index: int = 0  # element of an array job; 0 for an ordinary job
    cpu_time_s: float | None = None
    max_mem_mb: float | None = None
    avg_mem_mb: float | None = None
    run_time_s: float | None = None
    mem_limit_mb: float | None = None
    exit_reason: str | None = None  # why LSF ended the job, in LSF's words; None if it did not
    pend_reason: str | None = None  # why the job waits, in LSF's words; None unless it is PEND
    pend_time_s: float | None = None  # how long the job has waited, or waited before it started
    start_time: str | None = None  # when it started, ISO 8601, the submit host's local time
    time_left_s: float | None = None  # what is left of its walltime; None unless it is RUN

    def timing(self) -> dict[str, str | float | None]:
        return {
            "pend_reason": self.pend_reason,
            "pend_time_s": self.pend_time_s,
            "start_time": self.start_time,
            "time_left_s": self.time_left_s,
        }

    def usage(self) -> dict[str, float | None]:
        return {
            "cpu_time_s": self.cpu_time_s,
            "max_mem_mb": self.max_mem_mb,
            "avg_mem_mb": self.avg_mem_mb,
            "run_time_s": self.run_time_s,
            "mem_limit_mb": self.mem_limit_mb,
        }

    @property
    def state(self) -> str:
        return STATE_MAP.get(self.stat, "UNKNOWN")


def _tail(text: str, n: int = 20) -> str:
    lines = text.strip().splitlines()
    return "\n".join(lines[-n:])


class LsfRunner:
    def __init__(
        self,
        cfg: LsfConfig,
        *,
        run: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
    ):
        self.cfg = cfg
        self._run = run

    # --- plumbing ---

    def argv(self, tool: str, args: list[str]) -> list[str]:
        if self.cfg.profile:
            script = f'. {shlex.quote(self.cfg.profile)} >/dev/null 2>&1 || exit 97; exec "$0" "$@"'
            # Under sshd, bash sources ~/.bashrc even for `bash -c`; with lsf.norc the policy
            # can skip that (seconds per LSF call when .bashrc runs a conda hook or similar).
            bash = ["bash", "--noprofile", "--norc"] if self.cfg.norc else ["bash"]
            return [*bash, "-c", script, tool, *args]
        return [tool, *args]

    def _exec(
        self, tool: str, args: list[str], *, input: str | None = None
    ) -> subprocess.CompletedProcess[str]:
        try:
            return self._run(
                self.argv(tool, args),
                input=input,
                capture_output=True,
                text=True,
                timeout=self.cfg.timeout_s,
            )
        except FileNotFoundError as e:
            raise LsfError(f"{tool}: not found ({e})") from None
        except subprocess.TimeoutExpired:
            raise LsfError(f"{tool} did not finish within {self.cfg.timeout_s}s") from None

    # --- commands ---

    def bsub(self, args: list[str], script: str) -> BsubResult:
        cp = self._exec(self.cfg.bsub, args, input=script)
        m = BSUB_SUBMITTED_RE.search(cp.stdout)
        if cp.returncode != 0 or not m:
            detail = _tail(cp.stderr) or _tail(cp.stdout) or f"exit status {cp.returncode}"
            raise LsfError(f"bsub failed: {detail}")
        billing = BSUB_BILLING_RE.search(cp.stdout)
        return BsubResult(
            job_id=m.group(1),
            queue=m.group(2),
            billing_group=billing.group(1) if billing else None,
            raw_stdout=cp.stdout,
        )

    def bjobs(self, group: str, job_ids: list[str] | None = None) -> list[BjobsRow]:
        fmt = " ".join(BJOBS_FIELDS) + ' delimiter="|"'
        args = ["-a", "-noheader", "-o", fmt, "-g", group, *(job_ids or [])]
        cp = self._exec(self.cfg.bjobs, args)
        rows: list[BjobsRow] = []
        for line in cp.stdout.splitlines():
            parts = line.rstrip("\n").split("|", len(BJOBS_FIELDS) - 2)
            if (
                len(parts) != len(BJOBS_FIELDS) - 1
                or not parts[0].isdigit()
                or "|" not in parts[-1]
            ):
                continue
            jobid, jobindex, stat, exit_code, queue, exec_host, job_name = parts[:7]
            cpu_used, max_mem, avg_mem, run_time, memlimit = parts[7:12]
            pend_time, start_time, time_left = parts[12:15]
            pend_reason, exit_reason = _split_reasons(stat, parts[15])
            reason = _EXIT_REASON_RE.match(exit_reason.strip())
            rows.append(
                BjobsRow(
                    index=int(jobindex) if jobindex.isdigit() else 0,
                    cpu_time_s=parse_seconds(cpu_used),
                    max_mem_mb=parse_mb(max_mem),
                    avg_mem_mb=parse_mb(avg_mem),
                    run_time_s=parse_seconds(run_time),
                    mem_limit_mb=parse_mb(memlimit),
                    exit_reason=reason.group(1) if reason else None,
                    # LSF keeps printing a pending reason and a time left for a job that
                    # has moved on; each is passed on only in the state it belongs to.
                    pend_reason=parse_pend_reason(pend_reason) if stat == "PEND" else None,
                    pend_time_s=float(pend_time) if pend_time.strip().isdigit() else None,
                    start_time=parse_start_time(start_time),
                    time_left_s=parse_time_left(time_left) if stat == "RUN" else None,
                    job_id=jobid,
                    stat=stat,
                    exit_code=int(exit_code) if exit_code.isdigit() else None,
                    queue=None if queue == "-" else queue,
                    exec_host=None if exec_host == "-" else exec_host,
                    job_name=None if job_name == "-" else job_name,
                )
            )
        if cp.returncode != 0 and not rows and not BJOBS_NOT_FOUND_RE.search(cp.stderr + cp.stdout):
            raise LsfError(f"bjobs failed: {_tail(cp.stderr) or f'exit status {cp.returncode}'}")
        return rows

    def bkill(self, group: str, job_ids: list[str] | None) -> dict[str, str]:
        """Return job_id -> 'killed' | 'finished' | 'not_found'. None/[] kills the whole group.

        An array job is one id: 'killed' if any of its elements was.
        """
        args = ["-g", group, *(job_ids or ["0"])]
        cp = self._exec(self.cfg.bkill, args)
        out: dict[str, str] = {}
        for m in BKILL_TERMINATED_RE.finditer(cp.stdout):
            out[m.group(1)] = "killed"
        for m in BKILL_IN_PROGRESS_RE.finditer(cp.stderr):
            out[m.group(1)] = "killed"
        for m in BKILL_FINISHED_RE.finditer(cp.stderr):
            out[m.group(1)] = "finished"
        for m in BKILL_NOT_FOUND_RE.finditer(cp.stderr):
            out[m.group(1)] = "not_found"
        if cp.returncode != 0 and not out and not BJOBS_NOT_FOUND_RE.search(cp.stderr):
            raise LsfError(f"bkill failed: {_tail(cp.stderr) or f'exit status {cp.returncode}'}")
        return out
