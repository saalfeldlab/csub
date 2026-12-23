# Installing csub

Placeholders: `submit.example.org` is your submit host and `/data/lab` a directory under one
of your policy's allowed roots. The policy file marks its own placeholders with `CHANGEME`.

Steps 1 to 3 are done once, on the submit host. Step 4 is done where the agent runs, once per
machine that does not share your home directory with the submit host. What an agent can do in
each arrangement is described in the README, [Using csub from a workstation that runs an
agent](../README.md#using-csub-from-a-workstation-that-runs-an-agent).

## Prerequisites

- An LSF cluster whose compute nodes can run `bsub`, so jobs can submit jobs.
- Your home directory is shared between the submit host and the compute nodes: the job's
  wrapper reads the broker's records and the policy from there.
- Python 3.9 or newer on the submit host. The same interpreter path must exist on the compute
  nodes, because each job runs a copy of the broker on its node. The MCP server (`csub-mcp`)
  needs Python 3.10 or newer wherever it runs.
- Rootless podman works for your account on the compute nodes. Follow the one-time setup in the
  [agentic-sandbox README](https://github.com/JaneliaScientificComputingSystems/agentic-sandbox).

## 1. Install the broker on the submit host

Install csub from a wheel or from the repository. From a wheel, if you have one (to build one,
run `python3 -m pip wheel --no-deps -w dist .` in a checkout and copy `dist/*.whl` to the
submit host):

```sh
pip3 install --user csub-0.1.0-py3-none-any.whl
```

From the repository (pip builds the package, which needs network access to fetch the build
backend):

```sh
git clone https://github.com/saalfeldlab/csub ~/csub
pip3 install --user ~/csub
```

Either way, also clone agentic-sandbox:

```sh
git clone https://github.com/JaneliaScientificComputingSystems/agentic-sandbox \
    ~/.local/share/csub/agentic-sandbox
```

This installs `~/.local/bin/csub`, `~/.local/bin/csub-broker` and `~/.local/bin/csub-mcp` (the
last works only with the `mcp` extra; see "Install the client" in step 4). Make sure
`~/.local/bin` is on your `PATH`. The broker finds agentic-sandbox at this path, the default of
the policy key `sandbox_scripts_dir`.

## 2. Install the policy

The policy is one file, [`deploy/broker.janelia.toml`](broker.janelia.toml). Copy it into place
and edit every `CHANGEME`:

```sh
mkdir -p -m 700 ~/.config/csub
install -m 600 ~/csub/deploy/broker.janelia.toml ~/.config/csub/broker.toml   # from a wheel: copy it from the checkout you built in
grep -n CHANGEME ~/.config/csub/broker.toml
```

`allowed_roots` are the directories jobs may mount (never your home directory) and `project`
under `[lsf]` is what your jobs are billed to; delete that line if your cluster does not bill
by project. On a cluster other than Janelia's, also replace the `[limits]` and `[queues.*]`
tables with your queues: every queue needs `mem_per_slot_mb` and `max_walltime_min`, GPU
queues `gpu = true` and `slots_per_gpu`, and `cpu_short_queue` and `cpu_default_queue` must name
two of your CPU queues. If your LSF profile is not `/etc/profile.d/profile.lsf.sh`, set
`profile` under `[lsf]` (`""` if there is none). The README's
[Policy](../README.md#policy) section explains every table and lists every key with its
default.

Check it:

```sh
echo '{"protocol":1,"op":"probe"}' | ~/.local/bin/csub-broker
```

The answer contains `"ok":true`. Otherwise it names the policy key that is wrong.

## 3. Smoke test

On the submit host, in a directory under an allowed root:

```sh
cd /data/lab/project
~/csub/deploy/smoke.sh
```

`smoke.sh` is in the repository's `deploy/` directory; if you installed the wheel, copy it from
the checkout you built it in. It runs a CPU job, a GPU job, a nested submission and three
requests that must be rejected. Its header describes `CSUB_SMOKE_GPU_QUEUE` (choose the GPU
queue) and `CSUB_SMOKE_CWD` (run it from off the cluster).

## 4. Connect the agent

How csub reaches the broker depends on whether `bsub` works on the machine where the agent
runs, and whether the agent runs in a sandbox you start yourself; the table is in the README,
[How it works](../README.md#how-it-works). `CSUB_TRANSPORT=local` needs no further setup
beyond `CSUB_MOUNTS`. ssh is set up in [4.2](#42-ssh-access-to-the-broker), sandboxes in
[4.3](#43-a-sandbox-you-start-yourself). An agent submitted as a csub job
([4.1](#41-the-agent-as-a-csub-job)) needs none of this: the job provides both the sandbox and
the socket.

### 4.1 The agent as a csub job

From a shell on the submit host, outside any sandbox, submit the command that starts the agent.
For example, a Python agent loop that may run for up to ten hours:

```sh
cd /data/lab/project
CSUB_TRANSPORT=local CSUB_MOUNTS="$PWD:rw" csub submit --walltime 600 \
    --allow api.anthropic.com --env ANTHROPIC_API_KEY -- python agent_loop.py
```

The shipped policy allows `api.anthropic.com` and `ANTHROPIC_*`; if you removed them, add them
back. `--env` without a value passes on the key from your shell, so it never appears on the
command line. The agent and its dependencies must be in the image or in a mount; `csub` is on
`PATH` inside the job (README, [Inside a job](../README.md#inside-a-job)).

With the `[agents]` table enabled in the policy, a job can run Claude Code itself, with your
settings and credentials bound in and its hosts allowed without a `--allow`:

```sh
CSUB_TRANSPORT=local CSUB_MOUNTS="$PWD:rw" csub submit --agent claude --walltime 60 \
    -- claude -p "Run the experiments described in PLAN.md"
```

The job's wrapper starts a broker outside the container and binds its socket in, so the agent
submits child jobs with plain `csub`, without ssh or network access to the submit host. Child
jobs stay inside the parent's mounts, hosts, image and session (README,
[How a child job inherits and narrows](../README.md#how-a-child-job-inherits-and-narrows)).

### 4.2 ssh access to the broker

The client runs `csub-broker` on the submit host over ssh, with a key whose forced command is
the broker. If this machine already has a csub key from an earlier installation, see
[Replacing a csub key](#appendix-replacing-a-csub-key).

#### Which key type

csub uses an RSA key of 4096 bits. Where OpenSSH 10.6 or newer runs on both machines, and on
every machine that shares this home directory, you can use OpenSSH's post-quantum hybrid type
instead:

| OpenSSH 10.6 or newer on both machines | Key type                                                  | Key file                      |
| -------------------------------------- | --------------------------------------------------------- | ----------------------------- |
| no                                     | RSA, 4096 bits                                            | `~/.ssh/csub_rsa4096`         |
| yes                                    | ML-DSA-44 + Ed25519, the post-quantum key type of OpenSSH | `~/.ssh/csub_mldsa44_ed25519` |

Each command prints `ssh-mldsa44-ed25519` if the key type is available and nothing if it is not:

```sh
ssh -Q key | grep -x ssh-mldsa44-ed25519
ssh submit.example.org 'ssh -Q key' | grep -x ssh-mldsa44-ed25519
```

Why not Ed25519, and the reasoning behind the two choices, is in the
[appendix](#appendix-replacing-a-csub-key).

#### Create the key

Run one of the two blocks on the machine where the agent runs. The key has no passphrase because
csub runs `ssh` without a terminal.

```sh
# RSA, 4096 bits
KEY=~/.ssh/csub_rsa4096
ssh-keygen -t rsa -b 4096 -N "" -f "$KEY" -C csub
```

```sh
# ML-DSA-44 + Ed25519
KEY=~/.ssh/csub_mldsa44_ed25519
ssh-keygen -t mldsa44-ed25519 -N "" -f "$KEY" -C csub
```

#### Install the key

Run in the same shell. The two `submit.example.org` commands use your ordinary login.

```sh
scp "${KEY:?}.pub" submit.example.org:csub_key.pub &&
ssh submit.example.org 'mkdir -p -m 700 ~/.ssh && k=$(cat csub_key.pub) && printf "\n%s\n" "restrict,command=\"$HOME/.local/bin/csub-broker\" $k" >> ~/.ssh/authorized_keys && chmod 600 ~/.ssh/authorized_keys && rm csub_key.pub'
```

Write the client configuration:

```sh
mkdir -p ~/.config/csub
ssh-keygen -lf "${KEY:?}" && cat > ~/.config/csub/client.toml <<EOF
ssh_host = "submit.example.org"   # required: the client has no default host
ssh_key  = "~/.ssh/$(basename "$KEY")"
EOF
```

#### Install the client

Nothing to do on a machine that shares your home directory with the submit host: step 1
installed the client there. Elsewhere, install it from the repository or the wheel as in step 1
(Python 3.10 or newer for MCP; drop `[mcp]` for the CLI alone):

```sh
git clone https://github.com/saalfeldlab/csub ~/csub
python3 -m pip install --user "$HOME/csub[mcp]"
# or: python3 -m pip install --user "csub-0.1.0-py3-none-any.whl[mcp]"
```

For a sandbox you start yourself, install the client into a venv instead; see 4.3.

#### Check

The first command uses the new key and no existing connection; it prints the broker's answer,
JSON with `"ok": true`. If it prints `Permission denied` or `command not found`, the key is not
installed with the forced command: repeat "Install the key". For an ML-DSA-44 + Ed25519 key,
`Permission denied` can also mean that the submit host's ssh server is older than 10.6: create
an RSA key instead. If your `client.toml` sets `ssh_user`, `ssh_port` or `ssh_opts`, add `-l`,
`-p` and those options to the first command. The second command checks the client configuration
and prints the broker's queues and limits.

```sh
echo '{"protocol":1,"op":"probe"}' | ssh -T -o ControlPath=none -o BatchMode=yes -i "${KEY:?}" -o IdentitiesOnly=yes -o IdentityAgent=none submit.example.org
csub probe
```

If you reach the submit host through a jump host, see `CSUB_SSH_OPTS` in the README's
[Client configuration](../README.md#client-configuration).

#### Without the cluster filesystem

On a machine that does not mount the cluster's directories, such as a laptop, paths are the
cluster's: `CSUB_MOUNTS` and `--cwd` name directories on the cluster, and `--cwd` is required
because the client's own working directory does not exist there. `csub logs` fails and
`csub wait` shows no output tail, since output is read from the filesystem. Example 1 in the
README's [workstation section](../README.md#1-claude-code-on-a-laptop-mcp-server-over-ssh) shows
the setup.

### 4.3 A sandbox you start yourself

For an agent you launch with agentic-sandbox's `sandbox-run.sh` (bwrap) or `podman-run.sh`. A
process outside the sandbox serves a Unix socket; the sandbox gets the socket read-only and
`CSUB_TRANSPORT=unix`. No ssh client, key or network allowance is needed inside the sandbox.

Run everything in this section in one bash shell, starting with:

```bash
CSUB=~/.local/share/csub        # client venv and agentic-sandbox checkout
D=$(mktemp -d /tmp/csub.XXXX)   # socket directory; Unix socket paths may not exceed about 100 characters
PYTHON_BINDS=()
cd /data/lab/project
export CSUB_MOUNTS="$PWD:rw"
```

`CSUB_MOUNTS` lists the project directories jobs may use; on a machine without the cluster
filesystem these are cluster paths (4.2). If this machine does not share your home directory
with the submit host, clone agentic-sandbox to `$CSUB/agentic-sandbox` as in step 1.

#### Install the client

Install the client into its own venv rather than binding all of `~/.local` into the sandbox. A
venv is not self-contained: its base interpreter must be visible in the sandbox too. The
commands install from the checkout `~/csub`; with a wheel, install the wheel file instead.
Choose one:

- **System Python, CLI only, bwrap only.** bwrap shows the host's `/usr`; a podman image has
  its own. A system Python older than 3.10 cannot run the MCP extra.

  ```bash
  /usr/bin/python3 -m venv "$CSUB/venv"
  "$CSUB"/venv/bin/python3 -m pip install ~/csub
  ```

- **A separate Python 3.10 or newer, with MCP, bwrap or podman.** For example a conda or pixi
  environment. Its prefix is bound read-only into the sandbox; for podman it must run in the
  image.

  ```bash
  PYTHON_PREFIX=/absolute/path/to/python-environment
  "$PYTHON_PREFIX"/bin/python3 -m venv "$CSUB/venv"
  "$CSUB"/venv/bin/python3 -m pip install "$HOME/csub[mcp]"
  PYTHON_BINDS=(--ro "$PYTHON_PREFIX")
  ```

#### Serve the socket

Run one of these, and stop it when the session ends:

```bash
# where bsub works: the broker, confined to the sandbox's own mounts and hosts
~/.local/bin/csub-broker --serve "$D/sock" --envelope-mount "$PWD:rw" &
# elsewhere: a relay over the ssh setup from 4.2
~/.local/bin/csub relay "$D/sock" &
```

Give the broker every mount of the sandbox as `--envelope-mount PATH[:ro|rw]` and every
`--allow` host jobs should reach as `--envelope-host HOST`; what that bounds, and why a relay
cannot bound anything, is in the README, [A broker you start by hand](../README.md#a-broker-you-start-by-hand-the-envelope).
The ssh key stays in `~/.ssh`, outside the sandbox. If the container runtime cannot pass a host
Unix socket in (for example when containers run in a VM, as with Docker Desktop on macOS), give
the container the key from 4.2 and network access to port 22 on the submit host instead.

#### With bwrap (`sandbox-run.sh`)

bwrap binds the current directory and passes exported variables with `--env`. Export these only
after the relay or broker is running: a relay whose own transport is the socket it serves would
forward to itself, and csub refuses to start that way. Check the connection:

```bash
export CSUB_TRANSPORT=unix CSUB_SOCKET="$D/sock"
"$CSUB"/agentic-sandbox/scripts/sandbox-run.sh --ro "$D/sock" --ro "$CSUB" "${PYTHON_BINDS[@]}" \
    --env CSUB_TRANSPORT --env CSUB_SOCKET --env CSUB_MOUNTS -- "$CSUB"/venv/bin/csub probe
```

Then start the agent with the same flags. For Claude Code with the MCP client (the three
`--allow` hosts are the ones Claude Code needs):

```bash
claude mcp add --scope user csub -- "$CSUB"/venv/bin/csub-mcp
"$CSUB"/agentic-sandbox/scripts/sandbox-run.sh --claude \
    --allow api.anthropic.com --allow claude.ai --allow platform.claude.com \
    --ro "$D/sock" --ro "$CSUB" "${PYTHON_BINDS[@]}" \
    --env CSUB_TRANSPORT --env CSUB_SOCKET --env CSUB_MOUNTS -- claude
```

#### With podman (`podman-run.sh`)

Unlike bwrap, podman binds nothing by default and masks no credentials: bind only what is
needed, never your home directory. `--keep-id` makes the container user and home match yours
and needs the subuid setup from the agentic-sandbox README. There is no `--env`, so variables go
after `--`, and the working directory is the image's. The image needs `python3`, which
`podman-run.sh` uses for `--allow`; the agentic-sandbox images have it. Check the connection:

```bash
IMAGE=ghcr.io/janeliascientificcomputingsystems/agentic-sandbox-lite:latest
"$CSUB"/agentic-sandbox/scripts/podman-run.sh --image "$IMAGE" --keep-id \
    --rw "$PWD" --ro "$D/sock" --ro "$CSUB" "${PYTHON_BINDS[@]}" -- \
    env CSUB_TRANSPORT=unix CSUB_SOCKET="$D/sock" CSUB_MOUNTS="$CSUB_MOUNTS" CSUB_IMAGE="$IMAGE" \
    "$CSUB"/venv/bin/csub probe
```

Then start the agent with the same flags. For Claude Code with the MCP client:

```bash
claude mcp add --scope user csub -- "$CSUB"/venv/bin/csub-mcp
"$CSUB"/agentic-sandbox/scripts/podman-run.sh --image "$IMAGE" --keep-id --claude \
    --allow api.anthropic.com --allow claude.ai --allow platform.claude.com \
    --rw "$PWD" --ro "$D/sock" --ro "$CSUB" "${PYTHON_BINDS[@]}" -- \
    env CSUB_TRANSPORT=unix CSUB_SOCKET="$D/sock" CSUB_MOUNTS="$CSUB_MOUNTS" CSUB_IMAGE="$IMAGE" \
    sh -c 'cd "$1" && exec claude' sh "$PWD"
```

#### Other agents

agentic-sandbox's `--claude` copies `~/.claude.json`, where `claude mcp add --scope user`
registered the server, into the sandbox. Other MCP clients take the server with its full path,
since no venv is activated:

```json
{"mcpServers": {"csub": {"command": "/home/you/.local/share/csub/venv/bin/csub-mcp"}}}
```

With the CLI-only client, the agent calls `"$CSUB"/venv/bin/csub`.

## Tuning

Every request over ssh starts your login shell on the submit host, and bash reads `~/.bashrc`
even for a non-interactive command. Anything slow in there (a `conda` hook, `nvm`) is paid on
every `csub` call. Keep such lines behind an interactive guard, e.g. `[[ $- == *i* ]] || return`.
Setting `norc = true` in the policy's `[lsf]` table skips `~/.bashrc` for the broker's own
`bsub`/`bjobs`/`bkill` calls, but not for the login shell sshd starts.

## Appendix: replacing a csub key

Earlier versions of these instructions created an Ed25519 key (`~/.ssh/csub_ed25519`). The NSA
Cybersecurity Advisory "Immediate Actions to Push Toward Post-Quantum" (PP-26-4956, December
2026) names EdDSA, of which Ed25519 is one, among its examples of algorithms not approved in
CNSA 1.0 or CNSA 2.0, and names the CNSA 1.0 algorithms, among them RSA with at least 3072 bits
for signatures, as a possible interim solution for systems that cannot yet move to CNSA 2.0. It
does not say that Ed25519 is broken; csub switched as a precaution. Of the two key types csub
now offers, only RSA with at least 3072 bits is a CNSA 1.0 algorithm. ML-DSA-44 is not a CNSA
algorithm (CNSA 2.0 names ML-DSA-87, which OpenSSH 10.6 does not offer), and the hybrid key
still contains Ed25519.

The client's default key path changed from `~/.ssh/csub_ed25519` to `~/.ssh/csub_rsa4096`; a
configuration that relied on the default stops with "ssh key … not found" until you replace the
key or set `ssh_key` to the old file. To replace it: stop every `csub relay`, every `csub-mcp`
server and every agent that uses csub on this machine and on every machine that shares its home
directory. Then follow "Create the key" and "Install the key" in 4.2, set `ssh_key` in
`~/.config/csub/client.toml` to the new key file (adding the line if it is missing, and change
it in your shell startup file too if that sets `CSUB_SSH_KEY`), and run "Check". csub keeps an
ssh connection open for 2 minutes after a call and reuses it, so the second check command may
still use the old key until that connection has closed.

Then remove the old key. `OLD` is the old key file; adjust it if yours has another name. The
third command prints the lines that will be removed: one or more, each beginning with
`restrict,command=`. If a line does not, `OLD` is wrong; stop. The shell refuses to run the
remote commands if `OLD_KEY` is empty, because an empty pattern would match every line.

```sh
OLD=~/.ssh/csub_ed25519
OLD_KEY=; read -r _ OLD_KEY _ < "$OLD.pub"
ssh submit.example.org "grep -F '${OLD_KEY:?}' ~/.ssh/authorized_keys"
ssh submit.example.org "cp -p ~/.ssh/authorized_keys ~/.ssh/authorized_keys.before-csub-key-change && grep -vF '${OLD_KEY:?}' ~/.ssh/authorized_keys.before-csub-key-change > ~/.ssh/authorized_keys"
ssh submit.example.org "grep -cF '${OLD_KEY:?}' ~/.ssh/authorized_keys"
```

The last command prints `0`: the submit host no longer accepts the old key. If csub fails from
now on, restore the backup:

```sh
ssh submit.example.org 'cp -p ~/.ssh/authorized_keys.before-csub-key-change ~/.ssh/authorized_keys'
```

Otherwise delete the old key and the backup copy:

```sh
rm "${OLD:?}" "$OLD.pub"
ssh submit.example.org 'rm ~/.ssh/authorized_keys.before-csub-key-change'
```

Start `csub relay`, the `csub-mcp` servers and the agents again. If a container was given the
old key file, give it the new one and delete the old copy. Repeat on every machine that does
not share your home directory with the submit host; machines that share it share the csub key
and the client configuration. To move from RSA to ML-DSA-44 + Ed25519 later, follow the same
steps with `OLD=~/.ssh/csub_rsa4096`.
