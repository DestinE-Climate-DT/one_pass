"""Module to handle initialization of the TDigest object,
based on the current strategy used.

Currently the supported strategies are:
    - Serial
    - MPI (Message Parsing Interface)
"""

# pylint: disable=W0613,R0903,R0913,R0914,R0915,R0917

from logging import Logger
from typing import List, Optional

from crick import TDigest
from one_pass.mpi import MPI_get_indices
from one_pass.mp import MP_LAUNCHED


def initialise_mpi(size: int, compression: Optional[int]) -> List:
    """Initialize TDigest objects for MPI execution.

    Arguments
    ----------
    size : int
        Total number of spatial points to distribute.
    compression : int or None
        Compression parameter for TDigest. If None, defaults to 1.

    Returns
    -------
    list[TDigest or None]
        A sequence where local indices contain TDigest objects and
        remote indices contain None
    """
    start_index, end_index = MPI_get_indices(size)

    if compression is None:
        compression = 1

    # Handle case where this rank gets no work
    if start_index is None or end_index is None:
        return [None] * size

    # Local sequence contains TDigest objects only in the relevant indices
    # for the MPI worker, and None everywhere else. None is immutable, so can be copied
    # with '*' operation. However, TDigest needs to be initialized separately
    local_sequence = (
        [None] * start_index
        + [TDigest(compression=compression) for _ in range(start_index, end_index)]
        + [None] * (size - end_index)
    )
    return local_sequence


def initialise_no_mpi(
    size: int, compression: Optional[int], logger: Optional[Logger] = None
) -> Optional[List]:
    """Initialize a list of empty TDigest objects for non-MPI execution.

    Arguments
    ----------
    size : int
        Total number of spatial points (length of the flat TDigest list).
    compression : int or None
        Compression parameter for TDigest. If None, defaults to 1.
    logger : Logger, optional
        Logger instance for diagnostic messages.

    Returns
    -------
    list[TDigest] or None
        A sequence of empty TDigest objects with specified compression,
        or None if using MP mode (workers > 1) where workers manage their own TDigests
    """
    # In MP mode, workers manage their own TDigests (in memory or checkpoints)
    # Main process doesn't maintain the full array
    if MP_LAUNCHED:
        if logger is not None:
            logger.info("Initialising MP mode (TDigests managed by workers)")
        return None

    if compression is None:
        compression = 1

    if logger is not None:
        logger.info("Initialising digests")
    return [TDigest(compression=compression) for _ in range(size)]
