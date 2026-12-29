"""Command line: `vramlease serve | status | acquire`.

    vramlease serve                 # run the broker (VRAM budget from nvidia-smi)
    vramlease status                # show holders and the wait queue
    vramlease acquire 8000 --run python train.py   # hold 8 GiB for a command
"""
from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time

from .broker import DEFAULT_PORT, Broker
from .client import connect, gpu_lease
from .gpu import probe_total_mb
from .wire import LineReader, send_msg


def cmd_serve(args):
    if args.total_mb < 0:
        print("--total-mb must be a positive integer", file=sys.stderr)
        return 2
    total = args.total_mb or probe_total_mb()
    if not total or total <= 0:
        print("could not detect GPU VRAM via nvidia-smi; pass --total-mb", file=sys.stderr)
        return 2
    Broker(total, host=args.host, port=args.port).serve()
    return 0


def cmd_status(args):
    sock = connect(args.host, args.port)
    try:
        send_msg(sock, {"op": "status"})
        status = LineReader(sock).read()
    finally:
        try:
            sock.close()
        except OSError:
            pass
    if status is None:
        print("no reply from broker", file=sys.stderr)
        return 1
    if args.json:
        print(json.dumps(status, indent=2))
        return 0
    print(f"GPU budget: {status['used_mb']}/{status['total_mb']} MiB used, "
          f"{status['free_mb']} MiB free")
    for h in status["holders"]:
        flag = "  (revoking)" if h["revoked"] else ""
        print(f"  holding  {h['name']:24} {h['vram_mb']:>7} MiB  prio {h['priority']}{flag}")
    for w in status["waiters"]:
        print(f"  waiting  {w['name']:24} {w['vram_mb']:>7} MiB  prio {w['priority']}")
    return 0


def cmd_acquire(args):
    with gpu_lease(args.vram_mb, name=args.name, priority=args.priority,
                   preemptible=args.preemptible, host=args.host, port=args.port,
                   timeout=args.timeout) as lease:
        print(f"granted lease {lease.id} ({args.vram_mb} MiB of {lease.total_mb} MiB)",
              file=sys.stderr)
        run_cmd = list(args.run) if args.run else []
        if run_cmd and run_cmd[0] == "--":
            run_cmd = run_cmd[1:]
        if run_cmd:
            return subprocess.call(run_cmd)
        try:
            while not lease.revoke_requested:
                time.sleep(0.2)
            print("revoke requested by broker; releasing", file=sys.stderr)
        except KeyboardInterrupt:
            pass
    return 0


def main(argv=None):
    p = argparse.ArgumentParser(
        prog="vramlease",
        description="Cooperative GPU memory leasing for local processes.",
    )
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=DEFAULT_PORT)
    sub = p.add_subparsers(dest="cmd", required=True)

    ps = sub.add_parser("serve", help="run the broker")
    ps.add_argument("--total-mb", type=int, default=0,
                    help="VRAM budget in MiB (default: probe nvidia-smi)")
    ps.set_defaults(func=cmd_serve)

    pt = sub.add_parser("status", help="show holders and the wait queue")
    pt.add_argument("--json", action="store_true", help="print the raw status JSON")
    pt.set_defaults(func=cmd_status)

    pa = sub.add_parser("acquire", help="hold a lease for a command or until Ctrl-C")
    pa.add_argument("vram_mb", type=int, help="VRAM to reserve, in MiB")
    pa.add_argument("--name", help="label shown in `status` (default: script:pid)")
    pa.add_argument("--priority", type=int, default=0, help="higher is served first")
    pa.add_argument("--preemptible", action="store_true",
                    help="allow the broker to ask this job to release for higher priority")
    pa.add_argument("--timeout", type=float, default=None,
                    help="seconds to wait for the grant before giving up")
    pa.add_argument("--run", nargs=argparse.REMAINDER,
                    help="command to run while holding the lease")
    pa.set_defaults(func=cmd_acquire)

    args = p.parse_args(argv)
    return args.func(args)
