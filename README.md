# vramlease

**Cooperative GPU memory leasing for local processes.**

A tiny, dependency-free broker that lets several processes share one GPU by a
VRAM *budget* instead of a single all-or-nothing lock. Jobs that fit run
together; jobs that don't wait their turn; and a crashed job frees its share
instantly. Pure Python standard library — no CUDA bindings, no services, no pip
dependencies.

```python
from vramlease import gpu_lease

with gpu_lease(vram_mb=8000, name="sdxl"):
    render_image()          # VRAM is reserved here, released on exit
```

---

## Why this exists

I run a local-AI workstation where a language model, an image model, and the
occasional video job all share **one 16 GB GPU** — alongside a desktop that also
wants some of that memory. Launch two of them at once and you get a CUDA
out-of-memory crash, usually on whichever job was slower to allocate.

The usual fixes are blunt: a global mutex (only one job at a time, even when two
would fit) or careful manual sequencing (fragile, and useless once more than one
program is involved). `vramlease` is the small middle ground I wanted — a
coordinator that knows the GPU's memory budget and hands out **leases** against
it.

## How it works

Three ideas carry the whole design:

**1. A budget, not a mutex.** The broker holds a total VRAM figure (from
`nvidia-smi`, or whatever you pass). A lease request names how much it needs. The
broker grants it only when it fits alongside everything already running — so two
5 GB jobs serialize on a 8 GB card, but a 5 GB and a 2 GB job run side by side.
It's a [counting semaphore](https://en.wikipedia.org/wiki/Semaphore_(programming))
whose unit is a megabyte of VRAM.

**2. A lease is a TCP connection.** This is the part I'm happiest with. The
client holds its connection to the broker open for exactly as long as it holds
the lease. There are **no heartbeats and no timeouts to tune**: if the client
calls `release()`, exits, or crashes, the socket closes, the broker reads EOF,
and the VRAM is returned the same instant. Crash-safety isn't a feature I had to
build — it falls out of letting the transport represent the lease.

**3. Priority with cooperative preemption.** Waiters are served
highest-priority-first (FIFO within a priority). If the front waiter doesn't
fit, the broker asks lower-priority **preemptible** holders to release — it sends
them a `revoke` and lets them stop cleanly at a checkpoint. It never kills a job.

```
 budget: ########________  8192 MiB   (5000 used, 3192 free)
 holding  llm-router        5000 MiB  prio 1
 waiting  sdxl-render       6000 MiB  prio 3   ← doesn't fit; router is not preemptible
```

## Install

```bash
pip install vramlease          # once published
# or, from a checkout:
pip install -e .
```

No dependencies. `nvidia-smi` is used if present (to auto-detect the budget) but
is not required — pass `--total-mb` instead.

## Use

**Run the broker** (once per machine):

```bash
vramlease serve                 # budget auto-detected from nvidia-smi
vramlease serve --total-mb 8192 # or set it yourself (leave headroom for the desktop)
```

**From Python** — the normal way to use it:

```python
from vramlease import gpu_lease

# Block until 8 GiB is free, then hold it for the block.
with gpu_lease(vram_mb=8000, name="train", priority=2):
    train_one_epoch()

# A background job that yields to interactive work:
with gpu_lease(vram_mb=6000, name="batch", priority=0, preemptible=True) as lease:
    for batch in data:
        if lease.revoke_requested:     # someone important needs the GPU
            checkpoint()
            break
        step(batch)
```

**From the shell** — wrap any command:

```bash
vramlease acquire 8000 --run python generate.py     # holds 8 GiB for the run
vramlease status                                     # who holds what, who's waiting
```

## Design notes & limitations

Honest about the edges, because a tool that hides them is harder to trust:

- **Advisory, not enforced.** The broker trusts callers to request roughly what
  they'll use and to release on revoke. It coordinates cooperating processes; it
  is not a cgroup and cannot stop a program from allocating VRAM it never leased.
- **Head-of-line blocking.** To guarantee a high-priority job is never starved,
  the scheduler won't grant a lower-priority waiter ahead of a front waiter that
  doesn't yet fit — even if the smaller job *could* slot into the free space.
  Strict priority was the easier property to reason about; smarter backfilling is
  a natural next step.
- **One GPU.** The broker budgets a single device. Multi-GPU would mean a budget
  per index and placement in the request — deliberately out of scope for v0.
- **Localhost by default.** It binds `127.0.0.1`. Running it across a network
  would need auth; it's built for co-located processes on one box.

## Learning notes

*What I set out to learn, and what actually surprised me — this repo is partly a
notebook.*

- **Model a lease as a resource's lifetime, not a flag.** My first sketch had
  clients send periodic heartbeats and the broker expire stale leases. It worked
  but every value (interval, grace period) was a guess, and a GC pause could drop
  a healthy lease. Tying the lease to the TCP connection deleted that entire
  category of bugs: there's no "is it still alive?" question when the socket
  *is* the answer. The lesson that stuck — prefer a design where the failure mode
  you're worried about can't be represented.
- **A semaphore is the right shape, VRAM is just the unit.** Framing the problem
  as "a counting semaphore measured in megabytes" turned a vague scheduling idea
  into about forty lines. Naming the known abstraction first saved me from
  inventing a worse one.
- **Priority queues leak starvation if you're not careful.** The tempting
  optimization — "grant the small job behind the big one, there's room" — quietly
  lets a stream of small jobs starve a big high-priority one forever. I chose the
  strict, boring policy and *wrote down* the backfilling idea rather than
  smuggling it in.
- **Cooperative beats forceful for same-user processes.** I don't want a batch
  job killed mid-write; I want it told to wrap up. `revoke` as a request (not a
  `SIGKILL`) matches how these jobs actually share a machine.
- **Cross-platform sockets have sharp corners.** Checking "did the peer hang up?"
  without consuming data (`select` + `MSG_PEEK`, toggling blocking mode) behaves
  subtly differently across platforms; getting it right on Windows took the most
  iteration of anything here.

## Tests

```bash
python -m unittest discover -s tests -v
```

The suite starts a real broker on an ephemeral port and drives it through the
real client — budget fitting, queueing, priority ordering, and preemption all
run end to end.

## License

MIT © Nirry
