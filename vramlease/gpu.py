"""Optional GPU probing via nvidia-smi.

The broker works with any VRAM budget you give it; these helpers just save you
from typing the number when an NVIDIA card is present. Everything degrades to
None rather than raising, so a machine without nvidia-smi still runs the tests.
"""
import shutil
import subprocess


def _query(field, index=0):
    exe = shutil.which("nvidia-smi")
    if not exe:
        return None
    try:
        out = subprocess.run(
            [exe, f"--query-gpu={field}", "--format=csv,noheader,nounits", "-i", str(index)],
            capture_output=True,
            text=True,
            timeout=5,
            check=True,
        ).stdout.strip().splitlines()
        return int(out[0]) if out else None
    except (OSError, ValueError, subprocess.SubprocessError):
        return None


def probe_total_mb(index=0):
    """Total VRAM of GPU `index` in MiB, or None if nvidia-smi is unavailable."""
    return _query("memory.total", index)


def probe_free_mb(index=0):
    """Free VRAM of GPU `index` in MiB, or None if nvidia-smi is unavailable."""
    return _query("memory.free", index)
