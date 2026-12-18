"""Shared utility functions for statistics library modules."""

import os
import tempfile
from datetime import datetime
from pathlib import Path


def get_memmap_path(label: str) -> Path:
    """Return a path on /dev/shm (Linux) or the system temp directory.

    Parameters
    ----------
    label : str
        Short descriptive label embedded in the filename (e.g. ``"percentiles"``
        or ``"histogram_counts"``).

    Returns
    -------
    Path
        A unique, process-scoped path suitable for a temporary memory-mapped file.
    """
    filename = f"opa_mmap_{label}_{os.getpid()}.dat"
    shm_dir = Path("/dev/shm")
    if shm_dir.exists() and shm_dir.is_dir():
        return shm_dir / filename
    return Path(tempfile.gettempdir()) / filename


def get_now_str() -> str:
    """Get current timestamp as formatted string.

    Returns
    -------
    str
        Current timestamp formatted as "YYYY-MM-DD HH:MM:SS"
    """
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def make_attr(value: str = "") -> str:
    """Create attribute string with timestamp and OPA information.

    Parameters
    ----------
    value : str, optional
        Description of the values being assigned, by default ""

    Returns
    -------
    str
        Formatted attribute string with timestamp and OPA information.
    """
    return (
        f"{get_now_str()} OPA : {value} values assigned with the one_pass algorithm"
        "\n"
    )
