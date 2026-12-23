"""Every policy rule has a rejecting test; the spec's worked examples are checked exactly."""

import os
from dataclasses import replace

import pytest

from csub.broker.resolve import ResolveContext, ceil_cents, compute_slots, resolve, sanitize_name
from csub.protocol import CsubError
from tests.conftest import TEST_USER

GB = 1024


def reject(code, match, spec, policy, ctx):
    with pytest.raises(CsubError, match=match) as e:
        resolve(spec, policy, ctx)
    assert e.value.code == code, e.value
    return e.value


# --- slots, queues, walltime, GPUs, cost (spec vectors) --------------------------------


def test_compute_slots():
    assert compute_slots(4, 100 * GB, 15 * GB) == 7
    assert compute_slots(2, 0, 15 * GB) == 2
    assert compute_slots(1, 15 * GB, 15 * GB) == 1
    assert compute_slots(1, 15 * GB + 1, 15 * GB) == 2


@pytest.mark.parametrize(
    "fields, queue, slots, walltime",
    [
        ({"cpus": 4, "mem_mb": 100 * GB, "queue": "local"}, "local", 7, 60),
        ({"cpus": 4, "mem_mb": 100 * GB, "walltime_min": 90}, "local", 7, 90),
        ({"cpus": 2, "gpus": 1, "queue": "gpu_a100"}, "gpu_a100", 2, 120),
        ({"cpus": 1, "mem_mb": 80 * GB, "gpus": 1, "queue": "gpu_a100"}, "gpu_a100", 2, 120),
        ({"walltime_min": 90}, "local", 1, 90),
        ({"walltime_min": 30}, "short", 1, 30),
        ({"walltime_min": 60}, "short", 1, 60),
        ({"walltime_min": 61}, "local", 1, 61),
        ({}, "short", 1, 60),
        ({"gpus": 1, "queue": "gpu_l4"}, "gpu_l4", 1, 120),
        ({"gpus": 1, "queue": "gpu_short"}, "gpu_short", 1, 60),  # default clamped to queue max
        ({"gpus": 2, "cpus": 16, "queue": "gpu_l4"}, "gpu_l4", 16, 120),
    ],
)
def test_queue_slots_walltime(make_spec, policy, ctx, fields, queue, slots, walltime):
    job = resolve(make_spec(**fields), policy, ctx)
    assert (job.queue, job.slots, job.walltime_min) == (queue, slots, walltime)


def test_local_default_walltime_without_queue_is_short(make_spec, policy, ctx):
    job = resolve(make_spec(queue="local"), policy, ctx)
    assert job.walltime_min == 60  # default_cpu_walltime_min, queue explicitly chosen


@pytest.mark.parametrize(
    "fields, code, match",
    [
        ({"cpus": 100, "gpus": 1, "queue": "gpu_l4"}, "policy_violation", "strand GPUs"),
        ({"cpus": 17, "gpus": 2, "queue": "gpu_l4"}, "policy_violation", "strand GPUs"),
        ({"cpus": 129}, "policy_violation", "maximum is 128"),
        ({"gpus": 2, "queue": "gpu_rtx6000"}, "policy_violation", "maximum of 1"),
        ({"gpus": 9, "queue": "gpu_l4"}, "policy_violation", "maximum of 8"),
        ({"gpus": 1}, "invalid_request", "must name a queue"),
        ({"gpus": 1, "queue": "local"}, "policy_violation", "has no GPUs"),
        ({"queue": "gpu_l4"}, "policy_violation", "is a GPU queue"),
        ({"queue": "interactive"}, "policy_violation", "unknown or not permitted"),
        ({"queue": "short", "walltime_min": 61}, "policy_violation", "exceeds queue"),
        ({"queue": "local", "walltime_min": 30000}, "policy_violation", "exceeds queue"),
        ({"gpus": 1, "queue": "gpu_l4", "gpu_mem_gb": 40}, "policy_violation", "mixed-model"),
    ],
)
def test_resource_rejections(make_spec, policy, ctx, fields, code, match):
    reject(code, match, make_spec(**fields), policy, ctx)


def test_gmem_on_gpu_short(make_spec, policy, ctx):
    job = resolve(make_spec(gpus=1, queue="gpu_short", gpu_mem_gb=40), policy, ctx)
    assert "num=1:gmem=40G" in job.bsub_args("/state")


def test_cost(make_spec, policy, ctx, make_policy):
    job = resolve(make_spec(cpus=4, mem_mb=100 * GB, walltime_min=60), policy, ctx)
    assert job.estimated_max_cost_usd == pytest.approx(7 * 0.05)
    job = resolve(make_spec(cpus=2, gpus=1, queue="gpu_h100", walltime_min=120), policy, ctx)
    assert job.estimated_max_cost_usd == pytest.approx(2 * 2 * 0.05 + 1 * 2 * 0.65)
    assert job.to_response()["estimated_max_cost_usd"] == 1.5
    job = resolve(make_spec(walltime_min=5), policy, ctx)
    assert (
        job.to_response()["estimated_max_cost_usd"] == 0.01
    )  # 1 slot x 5 min = $0.004, shown as a maximum
    assert ceil_cents(0.35) == 0.35 and ceil_cents(0.0) == 0.0 and ceil_cents(0.004) == 0.01
    big = make_spec(cpus=128, queue="local", walltime_min=20160)
    reject("policy_violation", r"cost \$2150.40 .* cap of \$200.00", big, policy, ctx)
    unlimited = make_policy(limits={"max_estimated_cost_usd": 0})
    assert resolve(big, unlimited, ctx).estimated_max_cost_usd == pytest.approx(2150.4)


def test_policy_may_lower_max_slots(make_spec, make_policy, ctx):
    p = make_policy(limits={"max_slots": 8})
    reject("policy_violation", "maximum is 8", make_spec(cpus=9), p, ctx)


# --- mounts and cwd -------------------------------------------------------------------


def test_mounts_resolved_and_readonly_downgrade(make_spec, policy, ctx, project_dir, roots):
    spec = make_spec(
        mounts=[{"path": str(project_dir), "mode": "rw"}, {"path": str(roots.raw_ro), "mode": "rw"}]
    )
    job = resolve(spec, policy, ctx)
    assert [(m.path, m.mode) for m in job.mounts] == [
        (str(project_dir), "rw"),
        (str(roots.raw_ro), "ro"),
    ]


def test_mount_rejections(make_spec, policy, ctx, project_dir, roots, tmp_home, tmp_path):
    pd = str(project_dir)
    reject("invalid_request", "no mounts", make_spec(mounts=[]), policy, ctx)
    reject(
        "policy_violation",
        "outside the allowed roots",
        make_spec(mounts=[{"path": str(roots.outside)}]),
        policy,
        ctx,
    )
    reject(
        "policy_violation",
        "denied root",
        make_spec(mounts=[{"path": str(roots.denied)}]),
        policy,
        ctx,
    )
    reject(
        "policy_violation",
        "home directory",
        make_spec(mounts=[{"path": str(tmp_home)}]),
        policy,
        ctx,
    )
    reject(
        "policy_violation",
        "home directory",
        make_spec(mounts=[{"path": str(tmp_home / ".config")}]),
        policy,
        ctx,
    )
    reject(
        "policy_violation",
        "home directory",
        make_spec(mounts=[{"path": str(tmp_path.resolve())}]),
        policy,
        ctx,
    )
    reject(
        "invalid_request",
        "not a directory",
        make_spec(mounts=[{"path": pd + "/missing"}]),
        policy,
        ctx,
    )
    reject(
        "invalid_request",
        "overlap",
        make_spec(mounts=[{"path": pd}, {"path": str(roots.allowed)}]),
        policy,
        ctx,
    )
    sub = project_dir / "sub"
    sub.mkdir()
    reject(
        "invalid_request",
        "overlap",
        make_spec(mounts=[{"path": pd}, {"path": str(sub)}]),
        policy,
        ctx,
    )


def test_symlinked_mounts_are_rejected(make_spec, policy, ctx, project_dir, roots):
    escape = roots.allowed / "escape"
    escape.symlink_to(roots.outside)
    reject(
        "policy_violation", "not canonical", make_spec(mounts=[{"path": str(escape)}]), policy, ctx
    )
    alias = roots.allowed / "alias"
    alias.symlink_to(project_dir)
    reject(
        "policy_violation", "not canonical", make_spec(mounts=[{"path": str(alias)}]), policy, ctx
    )


def test_protected_dirs(make_spec, policy, ctx, project_dir):
    inside = project_dir / "broker-state"
    inside.mkdir()
    bad_ctx = replace(ctx, protected_dirs=ctx.protected_dirs + (str(inside),))
    reject("broker_misconfigured", "broker-owned path", make_spec(), policy, bad_ctx)
    sub = inside / "x"
    sub.mkdir()
    bad_ctx = replace(ctx, protected_dirs=(str(inside),))
    spec = make_spec(
        mounts=[{"path": str(project_dir)}, {"path": str(sub)}]
    )  # overlapping, but protected check first
    reject("broker_misconfigured", "broker-owned path", spec, policy, bad_ctx)
    spec = make_spec(mounts=[{"path": str(sub)}], cwd=str(sub))
    reject("policy_violation", "inside broker-owned", spec, policy, bad_ctx)


def test_cwd_rules(make_spec, policy, ctx, project_dir, roots):
    reject("invalid_request", "cwd is required", make_spec(cwd=None), policy, ctx)
    reject(
        "invalid_request", "not a directory", make_spec(cwd=str(project_dir / "nope")), policy, ctx
    )
    reject("policy_violation", "read-only mount", make_spec(cwd=str(roots.nrs)), policy, ctx)
    reject(
        "policy_violation",
        "not inside any read-write",
        make_spec(cwd=str(roots.outside)),
        policy,
        ctx,
    )
    sub = project_dir / "deep"
    sub.mkdir()
    link = project_dir / "link"
    link.symlink_to(sub)
    assert resolve(make_spec(cwd=str(link)), policy, ctx).cwd == str(sub)  # cwd is realpath'd


# --- image, env, hosts, scratch -------------------------------------------------------


def test_bwrap_takes_no_image(make_spec, make_policy, ctx):
    p = make_policy(broker={"sandbox": "bwrap"})
    job = resolve(make_spec(), p, ctx)
    assert job.sandbox == "bwrap" and job.image == ""
    assert job.to_response()["sandbox"] == "bwrap" and job.to_response()["image"] == ""
    # The default image is a no-op (a client.toml `image` must not break CPU jobs)...
    assert resolve(make_spec(image="ghcr.io/test/agent:latest"), p, ctx).image == ""
    # ...but asking for anything else would silently run on the host toolchain: refuse.
    reject("policy_violation", "bwrap", make_spec(image="ghcr.io/test/agent:v2"), p, ctx)
    # GPUs are passed to sandbox-run.sh as --gpu, so a GPU job is accepted under bwrap too.
    gpu_job = resolve(make_spec(gpus=1, queue="gpu_short"), p, ctx)
    assert gpu_job.sandbox == "bwrap" and gpu_job.gpus == 1


def test_image(make_spec, policy, ctx):
    assert resolve(make_spec(), policy, ctx).image == "ghcr.io/test/agent:latest"
    assert (
        resolve(make_spec(image="ghcr.io/test/agent:v2"), policy, ctx).image
        == "ghcr.io/test/agent:v2"
    )
    assert (
        resolve(make_spec(image="ghcr.io/test/other-gpu:1"), policy, ctx).image
        == "ghcr.io/test/other-gpu:1"
    )
    reject("policy_violation", "localhost", make_spec(image="localhost/agent:latest"), policy, ctx)
    reject("invalid_request", "registry-qualified", make_spec(image="ubuntu:22.04"), policy, ctx)
    reject(
        "policy_violation",
        "not in the allowed",
        make_spec(image="docker.io/library/ubuntu:22.04"),
        policy,
        ctx,
    )
    reject(
        "policy_violation",
        "not in the allowed",
        make_spec(image="ghcr.io/test/other-a/b:1"),
        policy,
        ctx,
    )


def test_env(make_spec, policy, ctx):
    job = resolve(
        make_spec(env={"OMP_NUM_THREADS": "4", "MY_PROJECT_X": "y", "CUDA_LAUNCH_BLOCKING": "1"}),
        policy,
        ctx,
    )
    assert job.env == {"CUDA_LAUNCH_BLOCKING": "1", "MY_PROJECT_X": "y", "OMP_NUM_THREADS": "4"}
    for key in ("PATH", "HOME", "LSB_JOBID", "CSUB_SOCKET", "CUDA_VISIBLE_DEVICES"):
        reject("invalid_request", "reserved", make_spec(env={key: "x"}), policy, ctx)
    reject("policy_violation", "not permitted", make_spec(env={"FOO": "x"}), policy, ctx)
    reject(
        "invalid_request",
        "#BSUB",
        make_spec(env={"MY_PROJECT_X": "a\n#BSUB -m host\n"}),
        policy,
        ctx,
    )


def test_hosts(make_spec, policy, ctx):
    job = resolve(make_spec(allow_hosts=["pypi.org", "foo.janelia.org"]), policy, ctx)
    assert job.allow_hosts == ("foo.janelia.org", "pypi.org")
    reject(
        "policy_violation",
        "host evil.example",
        make_spec(allow_hosts=["evil.example"]),
        policy,
        ctx,
    )
    # Pinned fnmatch semantics for policy globs: '*' crosses dots, so a policy entry
    # '*.janelia.org' admits a.b.janelia.org, and it does not admit the bare domain. (A plain
    # host in a request or in the parent check means exactly that host; see check_parent.)
    assert resolve(make_spec(allow_hosts=["a.b.janelia.org"]), policy, ctx).allow_hosts == (
        "a.b.janelia.org",
    )
    reject(
        "policy_violation", "host janelia.org", make_spec(allow_hosts=["janelia.org"]), policy, ctx
    )
    # A job's pattern is admitted when the policy's glob covers it; the job's '*' is literal
    # text to fnmatch, so a pattern cannot be wider than the policy entry it matches.
    assert resolve(make_spec(allow_hosts=["*.janelia.org"]), policy, ctx).allow_hosts == (
        "*.janelia.org",
    )
    assert resolve(make_spec(allow_hosts=["*.lab.janelia.org"]), policy, ctx).allow_hosts == (
        "*.lab.janelia.org",
    )
    reject("policy_violation", "is not permitted", make_spec(allow_hosts=["*.org"]), policy, ctx)
    reject(
        "policy_violation", "is not permitted", make_spec(allow_hosts=["*.pypi.org"]), policy, ctx
    )


def test_check_parent_hosts_are_exact(make_spec, policy, ctx):
    """Same rule as the proxy in exact mode: a plain entry is only itself, '*.d' is every host
    under d. A child cannot widen its parent through either."""
    from csub.broker.resolve import Parent, check_parent

    job = resolve(make_spec(allow_hosts=["pypi.org"]), policy, ctx)
    parent = Parent(
        session=None, image=None, mounts=job.mounts, allow_hosts=("pypi.org", "*.janelia.org")
    )
    for ok in [
        ("pypi.org",),
        ("a.janelia.org",),
        ("a.b.janelia.org",),
        ("*.janelia.org",),
        ("*.a.janelia.org",),
    ]:
        check_parent(replace(job, allow_hosts=ok), parent)
    for bad in [
        ("files.pypi.org",),
        ("janelia.org",),
        ("*.pypi.org",),
        ("*.org",),
        ("notjanelia.org",),
    ]:
        with pytest.raises(CsubError, match="not allowed in the parent"):
            check_parent(replace(job, allow_hosts=bad), parent)


def test_control_characters_in_paths_are_refused(make_spec, project_dir):
    """A directory whose name holds a newline is legal on Linux; as a mount or cwd it would put
    a #BSUB line into the spooled wrapper, where LSF honours it anywhere. Refused before
    resolve ever sees it."""
    from csub.protocol import ProtocolError

    evil = project_dir / "x\n#BSUB -E pwn.sh"
    evil.mkdir()
    with pytest.raises(ProtocolError, match="control character"):
        make_spec(cwd=str(evil))
    with pytest.raises(ProtocolError, match="control character"):
        make_spec(mounts=[{"path": str(evil)}])
    for bad in ("\t", "\r", "\x7f"):
        with pytest.raises(ProtocolError, match="control character"):
            make_spec(cwd=str(project_dir) + bad)


def test_scratch(make_spec, policy, ctx, make_policy):
    assert resolve(make_spec(scratch=True), policy, ctx).scratch is True
    reject(
        "policy_violation",
        "scratch",
        make_spec(scratch=True),
        make_policy(broker={"scratch": False}),
        ctx,
    )


# --- names ------------------------------------------------------------------------------


def test_sanitize_name():
    assert sanitize_name("my job!", ("x",), max_len=64) == "my_job"
    assert sanitize_name(None, ("/usr/bin/python3", "train.py"), max_len=64) == "python3"
    assert sanitize_name(None, "echo hi", max_len=64) == "script"
    assert sanitize_name("...", ("x",), max_len=64) == "job"
    assert len(sanitize_name("a" * 100, ("x",), max_len=10)) == 10


def test_names(make_spec, policy, ctx):
    job = resolve(make_spec(name="my job!"), policy, ctx)
    assert (job.name, job.job_name) == ("my_job", "csub-my_job")
    assert resolve(make_spec(), policy, ctx).name == "sh"
    assert resolve(make_spec(name="print-stats"), policy, ctx).name == "print-stats"
    assert (
        resolve(make_spec(name="integration.pointcloud"), policy, ctx).name
        == "integration.pointcloud"
    )
    for bad in ("my-int-job", "Spark_run", "janelia", "x.master", f"run-{TEST_USER}"):
        reject("policy_violation", "job name", make_spec(name=bad), policy, ctx)


# --- #BSUB injection, dependencies, lsf_extra ----------------------------------------------


def test_bsub_directive_injection(make_spec, policy, ctx):
    reject(
        "invalid_request",
        "#BSUB",
        make_spec(command="echo a\n#BSUB -q gpu_h100\necho b", shell=True),
        policy,
        ctx,
    )
    reject("invalid_request", "#BSUB", make_spec(command=["echo", "#BSUB -m host"]), policy, ctx)
    assert resolve(make_spec(command=["echo", "x #BSUB y"]), policy, ctx)


def test_depends_on(make_spec, policy, ctx):
    reject("not_found", "dependency 12", make_spec(depends_on=["12"]), policy, ctx)
    known = {
        "12": (TEST_USER, "testsess"),
        "13": (TEST_USER, "testsess"),
        "14": (TEST_USER, "other"),
    }
    ok_ctx = replace(ctx, lookup_job=known.get)
    job = resolve(make_spec(depends_on=["12", {"job_id": "13", "when": "ended"}]), policy, ok_ctx)
    args = job.bsub_args("/state")
    assert args[args.index("-w") + 1] == "done(12) && ended(13)"
    reject("not_found", "dependency 14", make_spec(depends_on=["14"]), policy, ok_ctx)
    # "exit" on an array job: all elements ended and at least one failed
    arr_ctx = replace(ok_ctx, is_array=lambda job_id: job_id == "13")
    spec = make_spec(
        depends_on=[{"job_id": "12", "when": "exit"}, {"job_id": "13", "when": "exit"}]
    )
    args = resolve(spec, policy, arr_ctx).bsub_args("/state")
    assert args[args.index("-w") + 1] == "exit(12) && ended(13) && numexit(13, >= 1)"
    spec = make_spec(depends_on=["13", {"job_id": "13", "when": "ended"}])
    args = resolve(spec, policy, arr_ctx).bsub_args("/state")
    assert args[args.index("-w") + 1] == "done(13) && ended(13)"


def test_lsf_extra(make_spec, policy, ctx, make_policy):
    reject("policy_violation", "not permitted", make_spec(lsf_extra=["-P proj"]), policy, ctx)
    p = make_policy(broker={"lsf_extra_allow": [r"-P \w+", r"-R select\[\w+\]", "-x"]})
    job = resolve(make_spec(lsf_extra=["-P proj", "-R select[avx2]", "-x"]), p, ctx)
    assert job.lsf_extra_argv == ("-P", "proj", "-R", "select[avx2]", "-x")
    assert job.bsub_args("/s")[-5:] == ["-P", "proj", "-R", "select[avx2]", "-x"]
    reject("policy_violation", "does not match", make_spec(lsf_extra=["-R rusage[m=1]"]), p, ctx)
    reject("policy_violation", "does not match", make_spec(lsf_extra=["-P"]), p, ctx)
    reject("policy_violation", "not permitted", make_spec(lsf_extra=["-sp 10"]), p, ctx)
    reject("policy_violation", "set by the broker", make_spec(lsf_extra=["-q gpu_h100"]), p, ctx)
    reject("policy_violation", "set by the broker", make_spec(lsf_extra=["-m host"]), p, ctx)
    reject("invalid_request", "not supported", make_spec(lsf_extra=["-Is"]), p, ctx)
    reject("invalid_request", "must start with a flag", make_spec(lsf_extra=["proj"]), p, ctx)
    reject("invalid_request", "quotation", make_spec(lsf_extra=["-P 'unterminated"]), p, ctx)
    reject("invalid_request", "empty value", make_spec(lsf_extra=["-P ''"]), p, ctx)


def test_lsf_extra_judges_every_token(make_spec, ctx, make_policy):
    """Nothing rides in behind a granted flag, and an attached value is not the granted flag."""
    p = make_policy(broker={"lsf_extra_allow": ["-R"]})
    for entry in ("-R x -E /tmp/pwn.sh", "-R x -m host", "-R x -q gpu_h100", "-R x -P victim"):
        reject("invalid_request", "one value", make_spec(lsf_extra=[entry]), p, ctx)
    reject("invalid_request", "second flag", make_spec(lsf_extra=["-R -E"]), p, ctx)
    for entry in ("-Rselect[avx2]", "-qgpu_h100", "-E/tmp/pwn.sh", "-mhost"):
        reject("policy_violation", "not permitted", make_spec(lsf_extra=[entry]), p, ctx)
    quoted = make_spec(lsf_extra=["-R 'select[avx2] span[hosts=1]'"])
    assert resolve(quoted, p, ctx).lsf_extra_argv == ("-R", "select[avx2] span[hosts=1]")


def test_lsf_extra_unsafe_flags_are_never_granted(make_spec, ctx, make_policy):
    """Flags that run a command or read a file outside the sandbox: no policy can list them,
    and a request naming one is refused even under a permissive policy."""
    from csub.broker.policy import LSF_EXTRA_OWNED, LSF_EXTRA_UNSAFE, PolicyError

    for flag in sorted(LSF_EXTRA_UNSAFE | LSF_EXTRA_OWNED):
        with pytest.raises(PolicyError, match="cannot be granted"):
            make_policy(broker={"lsf_extra_allow": [flag]})
    p = make_policy(broker={"lsf_extra_allow": ["-R", "-P"]})
    for entry in (
        "-E /bin/true",
        "-Ep /bin/true",
        "-L /bin/sh",
        "-f '/tmp/x > /tmp/y'",
        "-i /tmp/x",
        "-jsdl /tmp/j.xml",
        "-json /tmp/j.json",
        "-yaml /tmp/j.yaml",
        "-pack /tmp/jobs",
        "-hostfile /tmp/hosts",
        "-u someone@example.org",
    ):
        reject("invalid_request", "not supported", make_spec(lsf_extra=[entry]), p, ctx)


# --- the resolved job -----------------------------------------------------------------


def test_bsub_args_and_response(make_spec, policy, ctx, project_dir, roots):
    job = resolve(make_spec(cpus=2, walltime_min=30, name="demo"), policy, ctx)
    assert job.bsub_args("/home/u/.csub") == [
        "-q", "short", "-n", "2", "-W", "30",
        "-J", "csub-demo", "-g", f"/csub/{TEST_USER}/testsess",
        "-o", "/home/u/.csub/jobs/%J/lsf.out", "-env", "none",
    ]  # fmt: skip
    r = job.to_response()
    assert r["queue"] == "short" and r["slots"] == 2 and r["cwd"] == str(project_dir)
    assert r["mounts"] == [
        {"path": str(project_dir), "mode": "rw"},
        {"path": str(roots.nrs), "mode": "ro"},
    ]
    assert r["job_group"] == f"/csub/{TEST_USER}/testsess"
    assert job.keep_id is True and job.scratch_root == policy.scratch_root


def test_session_required(make_spec, policy, ctx):
    reject("invalid_request", "session", make_spec(session=None), policy, ctx)


def test_ctx_defaults_use_real_filesystem(tmp_home):
    c = ResolveContext(user="u", home=str(tmp_home))
    assert c.isdir(str(tmp_home)) and c.realpath(str(tmp_home)) == os.path.realpath(str(tmp_home))
    assert c.lookup_job("1") is None


def test_policy_project(make_spec, ctx, make_policy):
    p = make_policy(lsf={"project": "proj"}, broker={"lsf_extra_allow": ["-R"]})
    job = resolve(make_spec(lsf_extra=["-R select[avx2]"]), p, ctx)
    assert job.lsf_extra_argv == ("-P", "proj", "-R", "select[avx2]")
    assert job.bsub_args("/state")[-4:] == ["-P", "proj", "-R", "select[avx2]"]
    # with a project in the policy, a request may not supply its own -P (LSF would take the
    # last), even when the policy lists -P; the attached form is simply not a granted flag
    p = make_policy(lsf={"project": "proj"}, broker={"lsf_extra_allow": ["-P"]})
    reject("policy_violation", "set by the policy", make_spec(lsf_extra=["-P other"]), p, ctx)
    reject("policy_violation", "not permitted", make_spec(lsf_extra=["-Pother"]), p, ctx)
    # without one, -P is available through lsf_extra only if the policy lists it
    p = make_policy(broker={"lsf_extra_allow": ["-P"]})
    assert resolve(make_spec(lsf_extra=["-P other"]), p, ctx).lsf_extra_argv == ("-P", "other")
    p = make_policy(broker={"lsf_extra_allow": ["-R"]})
    reject("policy_violation", "not permitted", make_spec(lsf_extra=["-P other"]), p, ctx)


def test_agent_jobs(make_spec, policy, ctx, make_policy):
    reject(
        "policy_violation", "agent claude is not permitted", make_spec(agent="claude"), policy, ctx
    )
    hosts = ["api.anthropic.com", "claude.ai"]
    p = make_policy(agents={"claude": hosts}, broker={"allowed_hosts": ["pypi.org"]})
    job = resolve(make_spec(agent="claude", allow_hosts=["pypi.org"]), p, ctx)
    # the agent's hosts come from its policy entry, not from allowed_hosts
    assert job.agent == "claude" and job.allow_hosts == (
        "api.anthropic.com",
        "claude.ai",
        "pypi.org",
    )
    assert resolve(make_spec(), p, ctx).agent is None
    reject(
        "policy_violation",
        "agent opencode is not permitted by policy; allowed: claude",
        make_spec(agent="opencode"),
        p,
        ctx,
    )


def test_array_job(make_spec, policy, ctx, make_policy):
    job = resolve(make_spec(name="sweep", array=20, array_concurrent=4), policy, ctx)
    args = job.bsub_args("/home/u/.csub")
    assert args[args.index("-J") + 1] == "csub-sweep[1-20]%4"
    assert args[args.index("-o") + 1] == "/home/u/.csub/jobs/%J/lsf.%I.out"
    r = job.to_response()
    assert r["array"] == 20 and r["array_concurrent"] == 4
    # the response gives the estimate for one element and for the whole array
    assert r["estimated_max_cost_usd_total"] == pytest.approx(20 * r["estimated_max_cost_usd"])

    job = resolve(make_spec(name="sweep", array=3), policy, ctx)
    assert job.bsub_args("/s")[job.bsub_args("/s").index("-J") + 1] == "csub-sweep[1-3]"

    plain = resolve(make_spec(name="one"), policy, ctx)
    assert "array" not in plain.to_response() and plain.array is None

    # the default limit, a lower one, and arrays switched off
    assert policy.limits.max_array_size == 20000
    nocap = make_policy(limits={"max_estimated_cost_usd": 0})
    resolve(make_spec(array=20000), nocap, ctx)
    with pytest.raises(CsubError, match="exceeds the maximum of 20000") as e:
        resolve(make_spec(array=20001), nocap, ctx)
    assert e.value.code == "policy_violation"

    # the cost cap bounds the whole array, not one element
    cap = policy.limits.max_estimated_cost_usd
    one = resolve(make_spec(walltime_min=60), policy, ctx).estimated_max_cost_usd
    fits = int(cap / one)
    assert fits >= 2
    resolve(make_spec(walltime_min=60, array=fits), policy, ctx)
    with pytest.raises(CsubError, match="elements of .* exceeds the per-job cap") as e:
        resolve(make_spec(walltime_min=60, array=fits + 1), policy, ctx)
    assert e.value.code == "policy_violation" and f"{fits + 1} elements" in e.value.message
    small = make_policy(limits={"max_array_size": 10})
    with pytest.raises(CsubError, match="exceeds the maximum of 10"):
        resolve(make_spec(array=11), small, ctx)
    off = make_policy(limits={"max_array_size": 0})
    with pytest.raises(CsubError, match="array jobs are not permitted"):
        resolve(make_spec(array=2), off, ctx)
    resolve(make_spec(), off, ctx)


# --- multi-node jobs ------------------------------------------------------------------------


def test_multi_node_job(make_spec, policy, ctx, make_policy):
    job = resolve(make_spec(name="ddp", nodes=2, queue="gpu_h200_parallel"), policy, ctx)
    # whole nodes: every slot and GPU of each, all nodes together in slots and gpus
    assert (job.nodes, job.slots, job.gpus) == (2, 192, 16)
    assert job.node_ib and job.keep_id == policy.keep_id
    args = job.bsub_args("/s")
    assert args[args.index("-n") + 1] == "192"
    assert args[args.index("-R") + 1] == "span[ptile=96]"
    assert args[args.index("-gpu") + 1] == "num=8"  # LSF applies -gpu to each node
    assert args[args.index("-J") + 1] == "csub-ddp"
    r = job.to_response()
    assert r["nodes"] == 2 and r["slots"] == 192
    # 120 min: 192 slots at $0.05 and 16 GPUs at $0.80 an hour
    assert r["estimated_max_cost_usd"] == pytest.approx(2 * (192 * 0.05 + 16 * 0.80))

    eth = resolve(make_spec(nodes=2, queue="gpu_l4_parallel"), policy, ctx)
    assert not eth.node_ib and eth.slots == 128

    plain = resolve(make_spec(name="one"), policy, ctx)
    assert plain.nodes is None and "nodes" not in plain.to_response()
    assert "-R" not in plain.bsub_args("/s")

    for fields, code, match in (
        (
            {"nodes": 2},
            "invalid_request",
            "must name a queue; queues that take them: gpu_a100_parallel",
        ),
        ({"nodes": 2, "queue": "gpu_h200"}, "policy_violation", "does not take multi-node jobs"),
        (
            {"nodes": 5, "queue": "gpu_l4_parallel"},
            "policy_violation",
            "5 nodes exceeds the maximum of 4",
        ),
        ({"queue": "gpu_l4_parallel", "gpus": 1}, "policy_violation", "takes multi-node jobs only"),
        (
            {"nodes": 4, "queue": "gpu_b300_parallel", "walltime_min": 180},
            "policy_violation",
            "exceeds the per-job cap",
        ),
    ):
        with pytest.raises(CsubError, match=match) as e:
            resolve(make_spec(**fields), policy, ctx)
        assert e.value.code == code, fields

    off = make_policy(limits={"max_nodes": 0})
    with pytest.raises(CsubError, match="multi-node jobs are not permitted"):
        resolve(make_spec(nodes=2, queue="gpu_l4_parallel"), off, ctx)
    # the broker sets the job's span; a granted -R cannot add another
    granted = make_policy(broker={"lsf_extra_allow": ["-R"]})
    for entry in ("-R select[x]", '"-R" "span[hosts=1]"'):  # quoting the flag hides nothing
        with pytest.raises(CsubError, match="-R: not with nodes"):
            resolve(make_spec(nodes=2, queue="gpu_l4_parallel", lsf_extra=[entry]), granted, ctx)
