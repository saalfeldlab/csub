"""Raw protocol against a real csub-broker process backed by the fakes."""

import json
import os
import stat
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime

import pytest

pytestmark = pytest.mark.integration


def test_probe(broker, tmp_home):
    p = broker.ok({"protocol": 1, "op": "probe"})
    assert p["user"] and p["queues"]["gpu_a100"]["mem_per_slot_mb"] == 40960
    assert "state_dir" not in p and p["allowed_hosts"][-1] == "api.anthropic.com"


def test_submit_hello(
    broker, submit, project_dir, roots, tmp_home, fake_lsf, fake_sandbox, job_dir
):
    r = submit(["sh", "-c", "echo hello; echo err >&2"], name="hello")
    jid = r["job_id"]
    assert r["queue"] == "short" and r["slots"] == 1 and r["walltime_min"] == 60
    assert r["billing_group"] == "testlab" and r["estimated_max_cost_usd"] == 0.05
    assert r["job_dir"] == str(job_dir(jid)) and r["name"] == "hello"
    assert r["mounts"] == [
        {"path": str(project_dir), "mode": "rw"},
        {"path": str(roots.nrs), "mode": "ro"},
    ]

    e = broker.wait(jid)
    assert e["state"] == "DONE" and e["exit_code"] == 0 and e["source"] == "bjobs"
    assert e["cwd"] == str(project_dir) and e["session"] == "testsess" and e["name"] == "hello"
    assert (job_dir(jid) / "stdout").read_text() == "hello\n"
    assert (job_dir(jid) / "stderr").read_text() == "err\n"

    bdir = tmp_home / ".csub" / "jobs" / jid
    for name in ("request.json", "wrapper.sh", "meta.json"):
        assert stat.S_IMODE((bdir / name).stat().st_mode) == 0o600
    assert (bdir / "exit_code").read_text() == "0\n"
    assert "Successfully completed" in (bdir / "lsf.out").read_text()
    assert not list((tmp_home / ".csub" / "jobs" / ".pending").iterdir())
    req = json.loads((bdir / "request.json").read_text())
    assert (
        req["spec"]["command"] == ["sh", "-c", "echo hello; echo err >&2"]
        and req["resolved"]["slots"] == 1
    )

    user = broker.ok({"protocol": 1, "op": "probe"})["user"]
    lsf_job = fake_lsf.job(jid)
    assert lsf_job["group"] == f"/csub/{user}/testsess"
    assert (
        lsf_job["env_mode"] == "none" and lsf_job["name"] == "csub-hello" and lsf_job["slots"] == 1
    )
    assert lsf_job["out"] == str(bdir / "lsf.out")
    # nothing agent-controlled on the bsub command line (only the sanitized -J name)
    assert "echo hello" not in " ".join(lsf_job["argv"])

    rec = fake_sandbox.for_job(jid)
    assert rec["image"] == "ghcr.io/test/agent:latest" and rec["keep_id"] and not rec["gpu"]
    import csub as _csub

    client_src = os.path.realpath(os.path.dirname(_csub.__file__))
    assert rec["rw"] == [str(project_dir)]
    assert rec["ro"] == [str(roots.nrs), str(bdir / "csub.sock"), client_src]
    assert rec["allow"] == [] and rec["cmd"][:2] == ["/bin/sh", "-c"]


def test_exit_code_and_sandbox_failure(broker, submit, job_dir, monkeypatch):
    jid = submit(["sh", "-c", "exit 3"])["job_id"]
    e = broker.wait(jid)
    assert e["state"] == "EXIT" and e["exit_code"] == 3
    broker.env["CSUB_FAKE_SANDBOX_FAIL_RC"] = "125"
    jid = submit(["true"])["job_id"]
    e = broker.wait(jid)
    assert e["state"] == "EXIT" and e["exit_code"] == 125
    assert not job_dir(jid).exists()


def test_env_forwarding_and_hygiene(broker, submit, job_dir, project_dir):
    jid = submit(["env"], env={"OMP_NUM_THREADS": "4"}, gpus=0)["job_id"]
    broker.wait(jid)
    env = dict(
        line.split("=", 1)
        for line in (job_dir(jid) / "stdout").read_text().splitlines()
        if "=" in line
    )
    assert env["OMP_NUM_THREADS"] == "4" and env["LSB_JOBID"] == jid and env["CSUB_JOB_ID"] == jid
    assert env["HOME"] == f"{project_dir}/.csub/home" and env["CSUB_TRANSPORT"] == "unix"
    assert env["CSUB_SESSION"] == "testsess" and env["LSB_DJOB_NUMPROC"] == "1"
    for leaked in (
        "CSUB_FAKE_LSF_STATE",
        "CSUB_FAKE_SANDBOX_LOG",
        "PYTEST_CURRENT_TEST",
        "LSB_JOBGROUP",
    ):
        assert leaked not in env
    err = submit(["true"], env={"PATH": "/x"}, expect_ok=False)["error"]
    assert err["code"] == "invalid_request"


def test_gpu_job(broker, submit, fake_lsf, fake_sandbox, job_dir):
    r = submit(
        ["sh", "-c", "echo $CUDA_VISIBLE_DEVICES"], gpus=1, queue="gpu_short", gpu_mem_gb=40, cpus=2
    )
    jid = r["job_id"]
    assert r["walltime_min"] == 60 and r["estimated_max_cost_usd"] == pytest.approx(2 * 0.05 + 0.10)
    broker.wait(jid)
    assert (job_dir(jid) / "stdout").read_text() == "0\n"
    assert fake_lsf.job(jid)["gpus"] == 1 and fake_lsf.job(jid)["gmem_gb"] == 40
    assert fake_sandbox.for_job(jid)["gpu"] is True


def test_scratch(broker, submit, job_dir, roots, fake_sandbox):
    jid = submit(["sh", "-c", 'echo "$TMPDIR"; touch "$TMPDIR/x"'], scratch=True)["job_id"]
    broker.wait(jid)
    tmpdir = (job_dir(jid) / "stdout").read_text().strip()
    assert tmpdir == str(
        roots.scratch_root / broker.ok({"protocol": 1, "op": "probe"})["user"] / "csub" / jid
    )
    assert not (roots.scratch_root / "x").exists() and not list(roots.scratch_root.rglob("x"))
    assert tmpdir in fake_sandbox.for_job(jid)["rw"]


def test_allow_hosts(broker, submit, job_dir, fake_sandbox, fake_lsf):
    jid = submit(["sh", "-c", 'echo "$CSUB_FAKE_ALLOW_HOSTS"'], allow_hosts=["pypi.org"])["job_id"]
    broker.wait(jid)
    assert (job_dir(jid) / "stdout").read_text() == "pypi.org\n"
    assert fake_sandbox.for_job(jid)["allow"] == ["pypi.org"]
    before = len(fake_lsf.jobs())
    err = submit(["true"], allow_hosts=["evil.example"], expect_ok=False)["error"]
    assert err["code"] == "policy_violation" and len(fake_lsf.jobs()) == before


def test_status_and_kill_scoping(broker, submit, fake_lsf):
    jid = submit(["sleep", "30"])["job_id"]
    e = broker.wait(jid, states=("RUN",))
    assert e["exec_host"] == "fakehost01"
    assert jid in broker.status(session="testsess") and broker.status(session="othersess") == {}
    broker.error({"protocol": 1, "op": "status", "job_ids": ["999999"]}, "not_found")
    broker.error({"protocol": 1, "op": "kill", "job_ids": ["999999"]}, "not_found")
    # a job the user submitted by other means is invisible even if we guess its id
    r = fake_lsf.run("bsub", "-g", "/other/group", stdin="sleep 30\n")
    foreign = r.stdout.split("<")[1].split(">")[0]
    broker.error({"protocol": 1, "op": "status", "job_ids": [foreign]}, "not_found")
    assert foreign not in broker.status(session="testsess")
    k = broker.ok({"protocol": 1, "op": "kill", "job_ids": [jid]})
    assert k["killed"] == [jid] and k["already_finished"] == []
    e = broker.wait(jid)
    assert e["state"] == "EXIT"
    k = broker.ok({"protocol": 1, "op": "kill", "job_ids": [jid]})
    assert k["killed"] == [] and k["already_finished"] == [jid]
    fake_lsf.run("bkill", foreign)


def test_child_jobs_stay_inside_the_parent(
    broker, submit, project_dir, roots, int_policy_dict, policy_path
):
    """A per-job broker (--parent JOB_DIR) confines every request to what the parent got."""
    from tests.integration.conftest import Broker
    from tests.support.policyfile import write_policy

    parent = submit(["sleep", "30"], allow_hosts=["pypi.org", "*.lab.janelia.org"])
    other = submit(["sleep", "30"], session="othersess")["job_id"]
    child = Broker(broker.cmd + ["--parent", parent["broker_job_dir"]], broker.env)
    sub = project_dir / "sub"
    sub.mkdir()
    elsewhere = roots.allowed / "elsewhere"
    elsewhere.mkdir()
    rw = {"path": str(project_dir), "mode": "rw"}

    def req(**fields):
        job = {
            "command": ["true"],
            "cwd": str(project_dir),
            "mounts": [
                {"path": str(project_dir), "mode": "rw"},
                {"path": str(roots.nrs), "mode": "ro"},
            ],
            "session": "testsess",
            "allow_hosts": ["pypi.org", "api.lab.janelia.org"],
            **fields,
        }
        return {"protocol": 1, "op": "submit", "job": job}

    probe = child.ok({"protocol": 1, "op": "probe"})
    assert probe["allowed_hosts"] == ["*.lab.janelia.org", "pypi.org"]
    assert probe["allowed_images"] == [parent["image"]]
    assert probe["allowed_roots"] == [str(project_dir), str(roots.nrs)]
    assert probe["readonly_roots"] == [str(roots.nrs)]
    # policy tightened after the parent started: probe shows the intersection
    int_policy_dict["broker"]["allowed_hosts"].remove("*.janelia.org")
    int_policy_dict["broker"]["allowed_roots"].remove(str(roots.nrs))
    write_policy(policy_path, int_policy_dict)
    probe = child.ok({"protocol": 1, "op": "probe"})
    assert probe["allowed_hosts"] == ["pypi.org"] and probe["allowed_roots"] == [str(project_dir)]
    int_policy_dict["broker"]["allowed_hosts"].append("*.janelia.org")
    int_policy_dict["broker"]["allowed_roots"].append(str(roots.nrs))
    write_policy(policy_path, int_policy_dict)
    ok = child.ok(req(cwd=str(sub), mounts=[{"path": str(sub), "mode": "rw"}]))
    assert ok["session"] == "testsess"
    pv = "policy_violation"
    wider = req(mounts=[rw, {"path": str(elsewhere)}])
    assert "outside the parent" in child.error(wider, pv)["message"]
    upgraded = req(mounts=[rw, {"path": str(roots.nrs), "mode": "rw"}])
    assert "read-only in the parent" in child.error(upgraded, pv)["message"]
    assert (
        "not allowed in the parent" in child.error(req(allow_hosts=["github.com"]), pv)["message"]
    )
    # the parent's pattern covers hosts under lab.janelia.org, not lab.janelia.org itself
    assert (
        "not allowed in the parent"
        in child.error(req(allow_hosts=["lab.janelia.org"]), pv)["message"]
    )
    assert "parent's image" in child.error(req(image="ghcr.io/test/other-x:1"), pv)["message"]
    assert "parent's session" in child.error(req(session="othersess"), pv)["message"]
    child.error({"protocol": 1, "op": "status", "session": "othersess"}, pv)
    child.error({"protocol": 1, "op": "kill", "job_ids": [other]}, "not_found")
    assert set(child.status(session="testsess")) >= {parent["job_id"], ok["job_id"]}
    broker.ok({"protocol": 1, "op": "kill", "job_ids": [parent["job_id"], other]})


def test_top_level_envelope(broker, project_dir, roots):
    """--envelope-* bounds a top-level broker to the client sandbox's mounts and hosts."""
    from tests.integration.conftest import Broker

    env = Broker(
        broker.cmd
        + ["--envelope-mount", f"{project_dir}:rw", "--envelope-mount", f"{roots.nrs}:ro"]
        + ["--envelope-host", "pypi.org"],
        broker.env,
    )
    elsewhere = roots.allowed / "elsewhere"
    elsewhere.mkdir()
    sub = project_dir / "sub"
    sub.mkdir()

    def req(**fields):
        job = {
            "command": ["true"],
            "cwd": str(project_dir),
            "mounts": [
                {"path": str(project_dir), "mode": "rw"},
                {"path": str(roots.nrs), "mode": "ro"},
            ],
            "session": "anysess",
            "allow_hosts": ["pypi.org"],
            **fields,
        }
        return {"protocol": 1, "op": "submit", "job": job}

    pv = "policy_violation"
    probe = env.ok({"protocol": 1, "op": "probe"})
    assert probe["allowed_roots"] == [str(project_dir), str(roots.nrs)]
    assert probe["readonly_roots"] == [str(roots.nrs)]
    assert probe["allowed_hosts"] == ["pypi.org"]
    assert "default_image" in probe  # not narrowed: a top-level envelope has no image
    assert (
        env.ok(req(cwd=str(sub), mounts=[{"path": str(sub), "mode": "rw"}]))["session"] == "anysess"
    )
    wider = req(mounts=[{"path": str(project_dir), "mode": "rw"}, {"path": str(elsewhere)}])
    assert "outside the parent" in env.error(wider, pv)["message"]
    rw = {"path": str(project_dir), "mode": "rw"}
    upgraded = req(mounts=[rw, {"path": str(roots.nrs), "mode": "rw"}])
    assert "read-only in the parent" in env.error(upgraded, pv)["message"]
    assert "not allowed in the parent" in env.error(req(allow_hosts=["github.com"]), pv)["message"]
    # the same request through the unbounded broker is fine: the envelope is what refused it
    assert broker.ok(wider)


def test_kill_session(broker, submit):
    ids = [submit(["sleep", "30"])["job_id"] for _ in range(2)]
    for jid in ids:
        broker.wait(jid, states=("RUN",))
    k = broker.ok({"protocol": 1, "op": "kill", "session": "testsess"})
    assert k["killed"] == ids
    for jid in ids:
        assert broker.wait(jid)["state"] == "EXIT"


def test_dependencies(broker, submit, fake_lsf):
    a = submit(["sleep", "1"])["job_id"]
    b = submit(["true"], depends_on=[a])["job_id"]
    assert fake_lsf.job(b)["deps"] == [["done", a]]
    assert broker.status(b)[b]["state"] == "PEND"
    assert broker.wait(b, timeout=15)["state"] == "DONE"
    f = submit(["sh", "-c", "exit 1"])["job_id"]
    c = submit(["true"], depends_on=[{"job_id": f, "when": "ended"}])["job_id"]
    assert fake_lsf.job(c)["deps"] == [["ended", f]]
    assert broker.wait(c, timeout=15)["state"] == "DONE"
    assert submit(["true"], depends_on=["999999"], expect_ok=False)["error"]["code"] == "not_found"


def test_history_merge(broker, submit, fake_lsf):
    jid = submit(["sh", "-c", "exit 2"])["job_id"]
    broker.wait(jid)
    broker.env["CSUB_FAKE_LSF_CLEAN_PERIOD_S"] = "0"
    time.sleep(0.2)
    e = broker.status(jid)[jid]
    assert e["state"] == "EXIT" and e["exit_code"] == 2 and e["source"] == "exit_code"
    assert broker.status(session="testsess")[jid]["source"] == "exit_code"


def test_bsub_failure_leaves_no_state(broker, submit, tmp_home):
    broker.env["CSUB_FAKE_LSF_BSUB_FAIL"] = "Bad queue name. Job not submitted."
    err = submit(["true"], expect_ok=False)["error"]
    assert err["code"] == "lsf_error" and "Bad queue name" in err["message"]
    assert not list((tmp_home / ".csub" / "jobs" / ".pending").iterdir())
    assert not [p for p in (tmp_home / ".csub" / "jobs").iterdir() if p.name.isdigit()]


def test_rejections_through_the_wire(broker, submit, tmp_home, fake_lsf):
    assert (
        submit(["true"], image="localhost/x:1", expect_ok=False)["error"]["code"]
        == "policy_violation"
    )
    assert (
        submit(["true"], mounts=[{"path": str(tmp_home)}], expect_ok=False)["error"]["code"]
        == "policy_violation"
    )
    assert (
        submit("echo a\n#BSUB -q gpu_h100\n", shell=True, expect_ok=False)["error"]["code"]
        == "invalid_request"
    )
    assert (
        submit(["true"], name="my-int-job", expect_ok=False)["error"]["code"] == "policy_violation"
    )
    assert (
        submit(["true"], cpus=128, queue="local", walltime_min=20160, expect_ok=False)["error"][
            "code"
        ]
        == "policy_violation"
    )
    assert fake_lsf.jobs() == {}


def test_malformed_requests(broker):
    resp, rc, _ = broker.raw("not json")
    assert rc == 1 and resp["error"]["code"] == "invalid_request"
    resp, rc, _ = broker.raw('{"protocol": 2, "op": "probe"}')
    assert resp["error"]["code"] == "invalid_request"
    resp, rc, _ = broker.raw('{"protocol": 1, "op": "status"}')
    assert "session" in resp["error"]["message"]


def test_broken_policy_is_reported(broker, policy_path):
    policy_path.write_text("[broker\n")
    resp, rc, stderr = broker.raw('{"protocol": 1, "op": "probe"}')
    assert rc == 1 and resp["error"]["code"] == "broker_misconfigured" and "Traceback" not in stderr


def test_pending_cap(broker, submit, int_policy_dict, policy_path, fake_lsf):
    from tests.support.policyfile import write_policy

    int_policy_dict["limits"]["max_pending_per_session"] = 1
    write_policy(policy_path, int_policy_dict)
    a = submit(["sleep", "30"])["job_id"]
    broker.wait(a, states=("RUN",))
    b = submit(["true"], depends_on=[a])["job_id"]  # stays PEND behind a
    assert broker.status(b)[b]["state"] == "PEND"
    err = submit(["true"], expect_ok=False)["error"]
    assert err["code"] == "policy_violation" and "pending" in err["message"]
    broker.ok({"protocol": 1, "op": "kill", "session": "testsess"})


def test_parallel_submits(broker, submit):
    with ThreadPoolExecutor(5) as ex:
        ids = list(ex.map(lambda _: submit(["true"])["job_id"], range(5)))
    assert len(set(ids)) == 5
    for jid in ids:
        assert broker.wait(jid)["state"] == "DONE"


def test_status_reports_usage(broker, submit, broker_env):
    a = submit(["sleep", "30"])["job_id"]
    b = submit(["true"], depends_on=[a])["job_id"]  # stays PEND behind a
    e = broker.wait(a, states=("RUN",))
    # a running job: memory and run time so far, the memory it was given, no CPU total yet
    assert e["max_mem_mb"] == 12.0 and e["avg_mem_mb"] == 8.0 and e["mem_limit_mb"] == 15360.0
    assert e["run_time_s"] is not None and e["cpu_time_s"] is None
    p = broker.status(b)[b]
    assert p["state"] == "PEND" and p["max_mem_mb"] is None and p["cpu_time_s"] is None
    broker.ok({"protocol": 1, "op": "kill", "session": "testsess"})

    jid = submit(["sh", "-c", "exit 3"])["job_id"]
    e = broker.wait(jid)
    assert e["source"] == "bjobs" and e["exit_code"] == 3
    assert e["cpu_time_s"] == 0.5 and e["max_mem_mb"] == 12.0 and e["mem_limit_mb"] == 15360.0

    # once bjobs has forgotten the job, the figures come from LSF's summary in lsf.out
    broker.env = {**broker_env, "CSUB_FAKE_LSF_CLEAN_PERIOD_S": "0"}
    e = broker.status(jid)[jid]
    assert e["source"] == "exit_code" and e["state"] == "EXIT" and e["exit_code"] == 3
    assert e["cpu_time_s"] == 0.5 and e["max_mem_mb"] == 12.0 and e["avg_mem_mb"] == 8.0
    assert e["mem_limit_mb"] == 15360.0 and e["run_time_s"] is not None


def test_status_reports_why_a_job_waits_and_its_times(broker, submit, broker_env):
    a = submit(["sleep", "30"], walltime_min=10)["job_id"]
    e = broker.wait(a, states=("RUN",))
    b = submit(["true"], depends_on=[a])["job_id"]  # stays PEND behind a
    # a job that runs: no reason to wait (LSF still prints its last one), when it started,
    # how long it waited before that, and what is left of its 10 minutes
    assert e["pend_reason"] is None
    assert e["pend_time_s"] is not None and e["pend_time_s"] >= 0
    started = datetime.fromisoformat(e["start_time"])
    assert started.utcoffset() is not None  # the time says which timezone it is in
    assert abs(started.timestamp() - time.time()) < 120
    assert 8 * 60 <= e["time_left_s"] <= 10 * 60
    # a job that waits: LSF's reason without its closing ";", and nothing yet for the rest
    p = broker.status(b)[b]
    assert p["state"] == "PEND"
    assert p["pend_reason"] == "New job is waiting for scheduling"
    assert p["pend_time_s"] is not None
    assert p["start_time"] is None and p["time_left_s"] is None
    # a job that has ended keeps when it started and how long it waited, and nothing else
    broker.ok({"protocol": 1, "op": "kill", "job_ids": [a]})
    e = broker.wait(a)
    assert e["pend_reason"] is None and e["time_left_s"] is None
    assert e["start_time"] is not None and e["pend_time_s"] is not None
    broker.ok({"protocol": 1, "op": "kill", "job_ids": [b]})

    # once bjobs has forgotten the job, so are its times
    broker.env = {**broker_env, "CSUB_FAKE_LSF_CLEAN_PERIOD_S": "0"}
    e = broker.status(a)[a]
    assert e["source"] in ("exit_code", "record")
    assert e["pend_reason"] is None and e["pend_time_s"] is None
    assert e["start_time"] is None and e["time_left_s"] is None


def test_status_reports_why_lsf_ended_a_job(broker, submit, broker_env):
    jid = submit(["sleep", "30"])["job_id"]
    broker.wait(jid, states=("RUN",))
    broker.ok({"protocol": 1, "op": "kill", "job_ids": [jid]})
    e = broker.wait(jid)
    assert e["source"] == "bjobs" and e["state"] == "EXIT"
    assert e["exit_reason"] == "TERM_OWNER: job killed by owner"
    failed = submit(["sh", "-c", "exit 3"])["job_id"]
    assert broker.wait(failed)["exit_reason"] is None  # it failed by itself

    # once bjobs has forgotten the jobs, the reason is the line LSF left in lsf.out, also for
    # a job that was killed before it could record its exit code
    broker.env = {**broker_env, "CSUB_FAKE_LSF_CLEAN_PERIOD_S": "0"}
    e = broker.status(jid)[jid]
    assert e["source"] in ("exit_code", "record")
    assert e["exit_reason"] == "TERM_OWNER: job killed by owner"
    assert broker.status(failed)[failed]["exit_reason"] is None


# --- array jobs ---------------------------------------------------------------------------


def test_array_job(broker, submit, fake_lsf, job_dir, tmp_home):
    cmd = [
        "sh",
        "-c",
        'echo "i=$CSUB_ARRAY_INDEX n=$CSUB_ARRAY_SIZE lsf=$LSB_JOBINDEX"; '
        '[ "$CSUB_ARRAY_INDEX" != 3 ]',
    ]
    r = submit(cmd, name="sweep", array=4, array_concurrent=2)
    jid = r["job_id"]
    assert r["array"] == 4 and r["array_concurrent"] == 2
    assert r["estimated_max_cost_usd_total"] == pytest.approx(4 * r["estimated_max_cost_usd"])
    assert r["job_dir"] == str(job_dir(jid))

    e = broker.wait(jid)
    # element 3 exits 1: the array as a whole is EXIT, and says which element
    assert e["state"] == "EXIT" and e["exit_code"] == 1 and e["name"] == "sweep"
    assert e["array"] == {"size": 4, "counts": {"DONE": 3, "EXIT": 1}, "failed": [3]}
    # what the array used: the highest peak memory, the CPU time of all elements together
    assert e["max_mem_mb"] == 12.0 and e["cpu_time_s"] == 2.0 and e["mem_limit_mb"] == 15360.0
    assert e["run_time_s"] is not None and e["avg_mem_mb"] is None
    for i in (1, 2, 3, 4):
        assert (job_dir(jid) / str(i) / "stdout").read_text() == f"i={i} n=4 lsf={i}\n"
        bdir = tmp_home / ".csub" / "jobs" / jid
        assert (bdir / str(i) / "exit_code").read_text() == ("1\n" if i == 3 else "0\n")
        assert "Resource usage summary" in (bdir / f"lsf.{i}.out").read_text()
    assert not (job_dir(jid) / "stdout").exists()
    # one record for the array
    assert json.loads((bdir / "meta.json").read_text())["array_size"] == 4
    assert fake_lsf.jobs()[f"{jid}[1]"]["name"] == "csub-sweep[1]"

    # the session listing shows the array once
    listed = broker.status(session="testsess")
    assert list(listed) == [jid] and listed[jid]["array"]["size"] == 4


def test_array_status_after_lsf_forgot(broker, submit, broker_env, monkeypatch):
    jid = submit(["sh", "-c", "exit $((CSUB_ARRAY_INDEX - 1))"], array=2)["job_id"]
    broker.wait(jid)
    broker.env = {**broker_env, "CSUB_FAKE_LSF_CLEAN_PERIOD_S": "0"}  # bjobs no longer lists it
    e = broker.status(jid)[jid]
    assert e["state"] == "EXIT" and e["exit_code"] == 1 and e["source"] == "exit_code"
    assert e["array"] == {"size": 2, "counts": {"DONE": 1, "EXIT": 1}, "failed": [2]}
    # the figures then come from each element's lsf.<index>.out
    assert e["max_mem_mb"] == 12.0 and e["cpu_time_s"] == 1.0 and e["mem_limit_mb"] == 15360.0


def test_array_reason_of_an_element_that_saved_no_exit_code(broker, submit, broker_env, tmp_home):
    jid = submit(["sleep", "60"], array=2)["job_id"]
    broker.wait(jid, states=("RUN",))
    broker.ok({"protocol": 1, "op": "kill", "job_ids": [jid]})
    broker.wait(jid, states=("EXIT",))
    for index in (1, 2):  # as if LSF had killed each element before it could save its code
        (tmp_home / ".csub" / "jobs" / jid / str(index) / "exit_code").unlink(missing_ok=True)
    broker.env = {**broker_env, "CSUB_FAKE_LSF_CLEAN_PERIOD_S": "0"}  # bjobs no longer lists it
    e = broker.status(jid)[jid]
    assert e["state"] == "UNKNOWN" and e["array"]["counts"] == {"UNKNOWN": 2}
    assert e["exit_reason"] == "TERM_OWNER: job killed by owner"


def test_array_all_done(broker, submit):
    jid = submit(["true"], array=3)["job_id"]
    e = broker.wait(jid)
    assert e["state"] == "DONE" and e["exit_code"] == 0
    assert e["array"] == {"size": 3, "counts": {"DONE": 3}, "failed": []}


def test_array_concurrency_and_kill(broker, submit, fake_lsf):
    jid = submit(["sleep", "60"], array=4, array_concurrent=2)["job_id"]
    e = broker.wait(jid, states=("RUN",))
    from tests.support.procs import wait_until

    e = wait_until(
        lambda: (s := broker.status(jid)[jid]) and s["array"]["counts"].get("RUN") == 2 and s,
        timeout=20,
        what="two elements running",
    )
    assert e["state"] == "RUN" and e["exit_code"] is None
    assert e["array"]["counts"] == {"RUN": 2, "PEND": 2}  # no more than array_concurrent
    # the array's reason to wait is that of its first waiting element; its start is that of
    # the first element to start, and it has no time left of its own
    assert e["pend_reason"] == "New job is waiting for scheduling"
    assert e["start_time"] is not None and e["pend_time_s"] is not None
    assert e["time_left_s"] is None

    k = broker.ok({"protocol": 1, "op": "kill", "job_ids": [jid]})
    assert k["killed"] == [jid] and k["already_finished"] == []
    e = broker.wait(jid, states=("EXIT",))
    assert e["array"]["counts"] == {"EXIT": 4} and e["array"]["failed"] == [1, 2, 3, 4]
    assert e["pend_reason"] is None  # nothing waits any more
    k = broker.ok({"protocol": 1, "op": "kill", "job_ids": [jid]})
    assert k["killed"] == [] and k["already_finished"] == [jid]


def test_array_kill_session_and_dependency(broker, submit):
    a = submit(["sleep", "60"], array=2)["job_id"]
    after = submit(["true"], depends_on=[{"job_id": a, "when": "ended"}])["job_id"]
    broker.wait(a, states=("RUN",))
    assert broker.status(after)[after]["state"] == "PEND"  # waits for every element
    k = broker.ok({"protocol": 1, "op": "kill", "session": "testsess"})
    assert a in k["killed"]
    broker.wait(a, states=("EXIT",))


def test_array_dependency_on_failure(broker, submit):
    # One element of three fails: a job waiting for "exit" runs, as it does after a failed job.
    a = submit(["sh", "-c", '[ "$CSUB_ARRAY_INDEX" != 2 ]'], array=3)["job_id"]
    on_exit = submit(["true"], depends_on=[{"job_id": a, "when": "exit"}])["job_id"]
    assert broker.wait(a)["state"] == "EXIT"
    assert broker.wait(on_exit)["state"] == "DONE"


def test_array_limits(broker, submit, int_policy_dict, policy_path):
    from tests.support.policyfile import write_policy

    # An element of an array cannot be named in a dependency or a status request.
    err = submit(["true"], depends_on=["12[3]"], expect_ok=False)["error"]
    assert err["code"] == "invalid_request" and "array" in err["message"]

    int_policy_dict["limits"]["max_array_size"] = 3
    int_policy_dict["limits"]["max_pending_per_session"] = 1
    write_policy(policy_path, int_policy_dict)
    err = submit(["true"], array=4, expect_ok=False)["error"]
    assert err["code"] == "policy_violation" and "maximum of 3" in err["message"]

    # A pending array is ONE pending job, however many elements wait.
    blocker = submit(["sleep", "60"])["job_id"]
    broker.wait(blocker, states=("RUN",))
    arr = submit(["true"], array=3, depends_on=[blocker])["job_id"]
    assert broker.status(arr)[arr]["array"]["counts"] == {"PEND": 3}
    err = submit(["true"], expect_ok=False)["error"]
    assert err["code"] == "policy_violation" and "1 pending" in err["message"]
    broker.ok({"protocol": 1, "op": "kill", "session": "testsess"})

    int_policy_dict["limits"]["max_array_size"] = 0
    write_policy(policy_path, int_policy_dict)
    err = submit(["true"], array=2, expect_ok=False)["error"]
    assert err["code"] == "policy_violation" and "not permitted" in err["message"]


# --- multi-node jobs ------------------------------------------------------------------------

NODE_CMD = [
    "sh",
    "-c",
    'echo "node $CSUB_NODE_INDEX of $CSUB_NODES head=$CSUB_HEAD_ADDR port=${CSUB_HEAD_PORT:+set} '
    'gpus=$CUDA_VISIBLE_DEVICES sock=${CSUB_SOCKET:-none}"; [ "$CSUB_NODE_INDEX" != "${FAIL:-0}" ]',
]


def _sandbox_runs(fake_sandbox, jid):
    lines = [json.loads(x) for x in fake_sandbox.log_path.read_text().splitlines()]
    return [r for r in lines if r["env"]["LSB_JOBID"] == jid]


def test_multi_node_job(broker, submit, fake_lsf, fake_sandbox, job_dir, tmp_home):
    r = submit(NODE_CMD, name="ddp", nodes=2, queue="gpu_h200_parallel", walltime_min=30)
    jid = r["job_id"]
    assert r["nodes"] == 2
    assert r["slots"] == 192 and r["gpus"] == 16 and r["queue"] == "gpu_h200_parallel"

    e = broker.wait(jid)
    assert e["state"] == "DONE" and e["exit_code"] == 0 and e["nodes"] == {"size": 2, "failed": []}
    bdir = tmp_home / ".csub" / "jobs" / jid
    for i in (1, 2):
        # each node ran the command in its own sandbox, with the head's address and no broker
        assert (job_dir(jid) / str(i) / "stdout").read_text() == (
            f"node {i} of 2 head=127.0.0.1 port=set gpus=0,1,2,3,4,5,6,7 sock=none\n"
        )
        assert (bdir / str(i) / "exit_code").read_text() == "0\n"
    assert (bdir / "exit_code").read_text() == "0\n" and (bdir / "worker.sh").exists()
    assert json.loads((bdir / "meta.json").read_text())["nodes"] == 2
    job = fake_lsf.jobs()[jid]
    assert job["slots"] == 192 and job["gpus"] == 8 and job["extra"]["-R"] == ["span[ptile=96]"]

    runs = _sandbox_runs(fake_sandbox, jid)
    assert len(runs) == 2
    for run in runs:
        # InfiniBand queue: the node's own network with the InfiniBand devices
        assert run["net"] == ["host-net", "ib"]
        assert run["gpu"] and run["keep_id"] and run["allow"] == []


def test_multi_node_worker_failure_and_ethernet_queue(broker, submit, fake_sandbox, job_dir):
    r = submit(NODE_CMD, nodes=3, queue="gpu_l4_parallel", walltime_min=30, env={})
    jid = r["job_id"]
    assert r["slots"] == 192
    assert broker.wait(jid)["state"] == "DONE"
    assert [run["net"] for run in _sandbox_runs(fake_sandbox, jid)] == [["host-net"]] * 3

    # one worker fails: the job fails with its code, and status says which node
    cmd = ["sh", "-c", 'echo "node $CSUB_NODE_INDEX"; [ "$CSUB_NODE_INDEX" != 2 ] || exit 7']
    jid = submit(cmd, nodes=3, queue="gpu_l4_parallel", walltime_min=30)["job_id"]
    e = broker.wait(jid)
    assert e["state"] == "EXIT" and e["exit_code"] == 7
    assert e["nodes"] == {"size": 3, "failed": [2]}
    assert (job_dir(jid) / "2" / "stdout").read_text() == "node 2\n"

    # the other workers are stopped when one fails; the job does not wait for them
    cmd = ["sh", "-c", '[ "$CSUB_NODE_INDEX" != 2 ] || exit 7; sleep 40']
    jid = submit(cmd, nodes=3, queue="gpu_l4_parallel", walltime_min=30)["job_id"]
    t0 = time.monotonic()
    e = broker.wait(jid)
    assert time.monotonic() - t0 < 30
    assert e["state"] == "EXIT" and e["exit_code"] == 7
    assert e["nodes"] == {"size": 3, "failed": [2]}
    # the reason is what LSF reports, and LSF saw the launcher's bkill of the other workers
    assert e["exit_reason"] == "TERM_OWNER: job killed by owner"


def test_multi_node_reports_why_lsf_ended_it(broker, submit, broker_env):
    # The launcher saves an exit code when LSF signals it, and LSF's reason is still reported.
    broker.env = {**broker_env, "CSUB_FAKE_LSF_MINUTE_S": "1"}
    jid = submit(["sleep", "60"], nodes=2, queue="gpu_l4_parallel", walltime_min=1)["job_id"]
    e = broker.wait(jid)
    assert e["state"] == "EXIT" and e["exit_code"] == 141
    assert e["exit_reason"] == "TERM_RUNLIMIT: job killed after reaching LSF run time limit"


def test_multi_node_kill_and_limits(broker, submit, fake_lsf):
    jid = submit(["sleep", "60"], nodes=2, queue="gpu_l4_parallel", walltime_min=30)["job_id"]
    broker.wait(jid, states=("RUN",))
    assert broker.ok({"protocol": 1, "op": "kill", "job_ids": [jid], "session": "testsess"})[
        "killed"
    ] == [jid]
    assert broker.wait(jid)["state"] == "EXIT"

    for fields, match in (
        ({"nodes": 2}, "must name a queue"),
        ({"nodes": 2, "queue": "gpu_l4"}, "does not take multi-node jobs"),
        ({"nodes": 5, "queue": "gpu_l4_parallel"}, "maximum of 4"),
        ({"nodes": 2, "queue": "gpu_l4_parallel", "gpus": 1}, "gpus: not with nodes"),
        ({"queue": "gpu_l4_parallel", "gpus": 1}, "multi-node jobs only"),
    ):
        err = submit(["true"], expect_ok=False, **fields)["error"]
        assert match in err["message"], fields
