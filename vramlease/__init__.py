"""vramlease — cooperative GPU memory leasing for local processes.

A tiny, dependency-free broker lets several processes share one GPU by a VRAM
*budget* instead of a single all-or-nothing lock: jobs that fit run together,
jobs that don't wait their turn, and a crashed job frees its share instantly
because a lease lives exactly as long as its TCP connection.

    from vramlease import gpu_lease

    with gpu_lease(vram_mb=8000, name="my-job"):
        run_the_model()        # released automatically on exit
"""
from .client import Lease, acquire, gpu_lease, connect, DEFAULT_PORT
from .broker import Broker
from .gpu import probe_total_mb, probe_free_mb

__version__ = "0.1.0"
__all__ = [
    "gpu_lease",
    "acquire",
    "Lease",
    "connect",
    "Broker",
    "probe_total_mb",
    "probe_free_mb",
    "DEFAULT_PORT",
]
