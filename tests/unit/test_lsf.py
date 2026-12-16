"""LSF command construction and output parsing with canned subprocess results."""

import subprocess
import time

import pytest

from csub.broker.lsf import LsfError, LsfRunner
from csub.broker.policy import LsfConfig


@pytest.fixture
def eastern(monkeypatch):
    """Start times carry the host's offset from UTC: give the host a known timezone."""
    monkeypatch.setenv("TZ", "America/New_York")
    time.tzset()
    yield
    monkeypatch.undo()
    time.tzset()


JANELIA_BSUB_OUT = "This job will be billed to flyem\nJob <1234> is submitted to queue <short>.\n"


class Runner:
    """Records argv and returns the next canned CompletedProcess."""

    def __init__(self, *results):
        self.results = list(results)
        self.calls = []

    def __call__(self, argv, **kw):
        self.calls.append((argv, kw))
        rc, out, err = self.results.pop(0)
        return subprocess.CompletedProcess(argv, rc, out, err)


def runner(*results, profile=""):
    r = Runner(*results)
    return LsfRunner(
        LsfConfig(profile=profile, bsub="/x/bsub", bjobs="/x/bjobs", bkill="/x/bkill"), run=r
    ), r


def test_bsub_parses_janelia_output():
    lsf, r = runner((0, JANELIA_BSUB_OUT, "Warning: something\n"))
    res = lsf.bsub(["-q", "short"], "#!/bin/sh\n")
    assert (res.job_id, res.queue, res.billing_group) == ("1234", "short", "flyem")
    argv, kw = r.calls[0]
    assert argv == ["/x/bsub", "-q", "short"] and kw["input"] == "#!/bin/sh\n"


def test_bsub_default_queue_and_no_billing():
    lsf, _ = runner((0, "Job <7> is submitted to default queue <local>.\n", ""))
    res = lsf.bsub([], "x")
    assert (res.job_id, res.queue, res.billing_group) == ("7", "local", None)


def test_bsub_failures():
    lsf, _ = runner((255, "", "gpu_h100: Bad queue name. Job not submitted.\n"))
    with pytest.raises(LsfError, match="Bad queue name") as e:
        lsf.bsub([], "x")
    assert e.value.code == "lsf_error"
    lsf, _ = runner((0, "something unexpected\n", ""))
    with pytest.raises(LsfError, match="something unexpected"):
        lsf.bsub([], "x")


def test_bsub_timeout_and_missing():
    def boom(argv, **kw):
        raise subprocess.TimeoutExpired(argv, 1)

    lsf = LsfRunner(LsfConfig(profile="", bsub="/x/bsub"), run=boom)
    with pytest.raises(LsfError, match="did not finish"):
        lsf.bsub([], "x")

    def missing(argv, **kw):
        raise FileNotFoundError("no bsub")

    lsf = LsfRunner(LsfConfig(profile="", bsub="/x/bsub"), run=missing)
    with pytest.raises(LsfError, match="not found"):
        lsf.bsub([], "x")


def test_bjobs_rows():
    out = (
        "1|0|RUN|-|short|4*h01:4*h02|csub-a|-|311 Mbytes|213 Mbytes|20 second(s)|15 G"
        "|690|Nov 29 14:21:47 2026|158:37 L|Not enough job slot(s): 5 hosts;|-\n"
        "2|0|EXIT|3|gpu_l4|h03|csub-b|1131.1 second(s)|6.8 Gbytes|3.5 Gbytes|62 second(s)|-"
        "|7|Dec  6 23:33:57 2026|-|-|-\n"
        "3|0|DONE|-|local|h04|-|0.7 second(s)|311 Mbytes|227 Mbytes|33 second(s)|15 G"
        "|3|Dec  6 23:33:57 2026|0:59 L|Not enough job slot(s): 5 hosts;|-\n"
        "4|0|PSUSP|-|local|-|x|-|-|-|0 second(s)|720 G|-|-|-|-|-\nJOBID junk\n"
    )
    lsf, r = runner((0, out, ""))
    rows = lsf.bjobs("/csub/u/s", ["1", "2"])
    argv, _ = r.calls[0]
    assert argv[:4] == ["/x/bjobs", "-a", "-noheader", "-o"]
    assert argv[4] == (
        "jobid jobindex stat exit_code queue exec_host job_name "
        "cpu_used max_mem avg_mem run_time memlimit pend_time start_time time_left "
        'pend_reason exit_reason delimiter="|"'
    )
    assert argv[5:] == ["-g", "/csub/u/s", "1", "2"]
    assert [(x.job_id, x.state, x.exit_code) for x in rows] == [
        ("1", "RUN", None),
        ("2", "EXIT", 3),
        ("3", "DONE", None),
        ("4", "SUSP", None),
    ]
    assert (
        rows[0].exec_host == "4*h01:4*h02"
        and rows[2].job_name is None
        and rows[3].exec_host is None
    )


def test_bjobs_empty_variants():
    for err in ("No unfinished job found\n", "Job <5> is not found\n", "No job group found\n"):
        lsf, _ = runner((255, "", err))
        assert lsf.bjobs("/g") == []
    lsf, _ = runner((255, "", "LSF daemon (LIM) not responding\n"))
    with pytest.raises(LsfError, match="LIM"):
        lsf.bjobs("/g")


def test_bkill_parsing():
    out = "Job <1> is being terminated\nJob <2> is being terminated\n"
    err = "Job <3>: Job has already finished\nJob <4>: No matching job found\n"
    lsf, r = runner((255, out, err))
    assert lsf.bkill("/g", ["1", "2", "3", "4"]) == {
        "1": "killed",
        "2": "killed",
        "3": "finished",
        "4": "not_found",
    }
    assert r.calls[0][0] == ["/x/bkill", "-g", "/g", "1", "2", "3", "4"]
    lsf, r = runner((0, "Job <9> is being terminated\n", ""))
    assert lsf.bkill("/g", None) == {"9": "killed"}
    assert r.calls[0][0] == ["/x/bkill", "-g", "/g", "0"]
    lsf, _ = runner((255, "", "No matching job found\n"))
    assert lsf.bkill("/g", None) == {}
    lsf, _ = runner((1, "", "bkill: cannot connect\n"))
    with pytest.raises(LsfError, match="cannot connect"):
        lsf.bkill("/g", ["1"])


def test_bjobs_usage(eastern):
    out = (
        "1|0|RUN|-|short|h01|a|-|311 Mbytes|213 Mbytes|20 second(s)|15 G"
        "|690|Nov 29 14:21:47 2026|158:37 L|Not enough job slot(s): 5 hosts;|-\n"
        "2|0|EXIT|130|gpu_l4|h03|b|1131.1 second(s)|6.8 Gbytes|3.5 Gbytes|62 second(s)|-"
        "|12|Dec  6 23:33|0:59 L|Job slot limit reached: 5 hosts;"
        "|TERM_MEMLIMIT: job killed after reaching LSF memory usage limit\n"
        "3|0|PEND|-|local|-|c|-|-|-|0 second(s)|720 G|6497|-|-"
        "|Resource limit defined on queue has been reached (Limit Name: a|b, Limit Value: 768);|-\n"
    )
    lsf, _ = runner((0, out, ""))
    running, failed, pending = lsf.bjobs("/g")
    assert running.usage() == {
        "cpu_time_s": None,
        "max_mem_mb": 311.0,
        "avg_mem_mb": 213.0,
        "run_time_s": 20.0,
        "mem_limit_mb": 15360.0,
    }
    assert failed.cpu_time_s == 1131.1 and failed.max_mem_mb == 6963.2
    assert failed.run_time_s == 62.0 and failed.mem_limit_mb is None
    assert pending.max_mem_mb is None and pending.run_time_s == 0.0
    assert pending.mem_limit_mb == 720 * 1024
    # why LSF ended a job is LSF's own line; a job LSF did not end has none
    assert failed.exit_reason == "TERM_MEMLIMIT: job killed after reaching LSF memory usage limit"
    assert running.exit_reason is None and pending.exit_reason is None
    # why a job waits is LSF's own line too, without its closing ";", and only while the job is
    # pending: LSF goes on printing the last reason for a job that runs or has ended. A "|" in
    # the sentence stays in it.
    assert pending.pend_reason == (
        "Resource limit defined on queue has been reached (Limit Name: a|b, Limit Value: 768)"
    )
    assert running.pend_reason is None and failed.pend_reason is None
    # how long each waited, when it started, and what a running job has left of its walltime
    assert (running.pend_time_s, failed.pend_time_s, pending.pend_time_s) == (690.0, 12.0, 6497.0)
    assert running.start_time == "2026-11-29T14:21:47-05:00" and pending.start_time is None
    assert failed.start_time is not None and failed.start_time[4:] == "-12-06T23:33:00-05:00"
    assert running.time_left_s == 158 * 3600 + 37 * 60
    assert failed.time_left_s is None and pending.time_left_s is None
    assert pending.timing() == {
        "pend_reason": pending.pend_reason,
        "pend_time_s": 6497.0,
        "start_time": None,
        "time_left_s": None,
    }


def test_parse_times_and_pend_reason(eastern):
    from datetime import datetime

    from csub.broker.lsf import parse_pend_reason, parse_start_time, parse_time_left

    assert parse_time_left("158:37 L") == 158 * 3600 + 37 * 60
    assert parse_time_left("0:5 E") == 300.0 and parse_time_left("2:00") == 7200.0
    assert parse_time_left("-") is None and parse_time_left("") is None
    assert parse_time_left("soon") is None and parse_time_left(None) is None

    assert parse_start_time("Dec  6 23:33:57 2026") == "2026-12-06T23:33:57-05:00"
    assert parse_start_time("Dec 13 14:21:47 2026 L") == "2026-12-13T14:21:47-05:00"
    # the offset is the one in force when the job started, not today's
    assert parse_start_time("Jul  4 09:00:00 2026") == "2026-07-04T09:00:00-04:00"
    # without a year in LSF's output: this year, or last year for a date still to come
    now = datetime(2027, 1, 2, 9, 0)
    assert parse_start_time("Jan  1 08:15", now=now) == "2027-01-01T08:15:00-05:00"
    assert parse_start_time("Dec 30 08:15", now=now) == "2026-12-30T08:15:00-05:00"
    assert parse_start_time("Feb 29 08:15", now=datetime(2028, 3, 1)) == "2028-02-29T08:15:00-05:00"
    assert parse_start_time("-") is None and parse_start_time("") is None
    assert parse_start_time("yesterday") is None and parse_start_time(None) is None

    assert parse_pend_reason("Job slot limit reached: 5 hosts;") == (
        "Job slot limit reached: 5 hosts"
    )
    assert parse_pend_reason("Job dependency condition not satisfied; ") == (
        "Job dependency condition not satisfied"
    )
    assert parse_pend_reason("-") is None and parse_pend_reason(" ") is None
    assert parse_pend_reason(None) is None


def test_bjobs_reasons_with_the_delimiter_in_them():
    # The two sentences are the end of the row. A job is never waiting and ended at once, so
    # whichever of them holds a "|" is told from the other by the job's state.
    head = "|0|{stat}|{code}|short|h01|a|-|-|-|0 second(s)|15 G|5|-|-|"
    out = (
        "1" + head.format(stat="PEND", code="-") + "waits | for | this;|-\n"
        "2" + head.format(stat="EXIT", code="140") + "old | reason;|TERM_RUNLIMIT: a | b\n"
        "3" + head.format(stat="DONE", code="-") + "old | reason;|-\n"
        "4" + head.format(stat="RUN", code="-") + "-|-\n"
        "5" + head.format(stat="RUN", code="-") + "a row cut short\n"
    )
    lsf, _ = runner((0, out, ""))
    rows = lsf.bjobs("/g")
    assert [r.job_id for r in rows] == ["1", "2", "3", "4"]
    assert rows[0].pend_reason == "waits | for | this" and rows[0].exit_reason is None
    assert rows[1].pend_reason is None and rows[1].exit_reason == "TERM_RUNLIMIT: a | b"
    assert rows[2].pend_reason is None and rows[2].exit_reason is None
    assert rows[3].pend_reason is None and rows[3].exit_reason is None


def test_parse_amounts():
    from csub.broker.lsf import parse_mb, parse_seconds

    assert parse_seconds("33 second(s)") == 33.0 and parse_seconds("1.09 sec.") == 1.09
    assert parse_seconds("-") is None and parse_seconds("") is None and parse_seconds(None) is None
    assert parse_seconds("12 Mbytes") is None
    assert parse_mb("47 MB") == 47.0 and parse_mb("1.23 MB") == 1.2
    assert parse_mb("2 Gbytes") == 2048.0 and parse_mb("15 G") == 15360.0
    assert parse_mb("512 Kbytes") == 0.5 and parse_mb("1 Tbytes") == 1024.0 * 1024
    assert parse_mb("-") is None and parse_mb("12") is None and parse_mb("3 parsecs") is None


LSF_OUT = """inside ok
Resource usage summary: not this one, the job printed it

------------------------------------------------------------
Successfully completed.

Resource usage summary:

    CPU time :                                   1.09 sec.
    Max Memory :                                 47 MB
    Average Memory :                             1.23 MB
    Total Requested Memory :                     15360.00 MB
    Delta Memory :                               15313.00 MB
    Max Swap :                                   -
    Max Processes :                              9
    Max Threads :                                23
    Run time :                                   1208 sec.
    Turnaround time :                            1209 sec.

The output (if any) is above this job summary.
"""


def test_parse_usage_summary():
    from csub.broker.lsf import parse_usage_summary

    assert parse_usage_summary(LSF_OUT) == {
        "cpu_time_s": 1.09,
        "max_mem_mb": 47.0,
        "avg_mem_mb": 1.2,
        "run_time_s": 1208.0,
        "mem_limit_mb": 15360.0,
    }
    nothing = dict.fromkeys(parse_usage_summary(LSF_OUT))
    assert parse_usage_summary("") == nothing
    assert parse_usage_summary("CPU time : 5 sec.\nMax Memory : 9 MB\n") == nothing
    # a job that never ran has a summary with no figures
    killed = "Resource usage summary:\n\n    CPU time :   -\n    Max Memory :   -\n"
    assert parse_usage_summary(killed) == nothing


def test_parse_exit_reason():
    from csub.broker.lsf import parse_exit_reason

    killed = LSF_OUT.replace(
        "Successfully completed.",
        "TERM_MEMLIMIT: job killed after reaching LSF memory usage limit.\n"
        "Exited with exit code 130.",
    )
    assert parse_exit_reason(killed) == (
        "TERM_MEMLIMIT: job killed after reaching LSF memory usage limit"
    )
    # a job that ended by itself has no reason, whatever it printed or was called
    assert parse_exit_reason(LSF_OUT) is None
    assert (
        parse_exit_reason(LSF_OUT.replace("Successfully completed.", "Exited with exit code 3."))
        is None
    )
    printed = LSF_OUT.replace(
        "inside ok", "TERM_OWNER: job killed by owner.\nExited with exit code 1."
    )
    assert parse_exit_reason(printed) is None
    assert parse_exit_reason("") is None
    assert (
        parse_exit_reason("TERM_OWNER: job killed by owner.\nExited with exit code 130.\n") is None
    )


def test_bjobs_array_elements():
    # Every element of an array is a row with the array's job id and its own index.
    out = (
        "7|1|DONE|-|short|h01|csub-a[1]|-|-|-|0 second(s)|15 G|-|-|-|-|-\n"
        "7|2|EXIT|3|short|h02|csub-a[2]|-|-|-|0 second(s)|15 G|-|-|-|-|-\n"
        "7|3|PEND|-|short|-|csub-a[3]|-|-|-|0 second(s)|15 G|-|-|-|-|-\n"
    )
    lsf, _ = runner((0, out, ""))
    rows = lsf.bjobs("/g", ["7"])
    assert [(x.job_id, x.index, x.state, x.exit_code) for x in rows] == [
        ("7", 1, "DONE", None),
        ("7", 2, "EXIT", 3),
        ("7", 3, "PEND", None),
    ]


def test_bkill_array():
    # A whole array by its id: one answer on stderr (LSF 10.1).
    lsf, _ = runner((0, "", "Job <7>: Operation is in progress\n"))
    assert lsf.bkill("/g", ["7"]) == {"7": "killed"}
    # The whole group: one line per element, named id[index].
    out = (
        "Job <7[1]> is being terminated\nJob <7[2]> is being terminated\n"
        "Job <8> is being terminated\n"
    )
    lsf, _ = runner((0, out, ""))
    assert lsf.bkill("/g", None) == {"7": "killed", "8": "killed"}
    lsf, _ = runner((255, "", "Job <7>: Job has already finished\n"))
    assert lsf.bkill("/g", ["7"]) == {"7": "finished"}
