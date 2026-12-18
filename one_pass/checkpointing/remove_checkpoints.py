"""Module for removing checkpoint files after computation completes."""

import os
from logging import Logger

from one_pass.request import Request


def _remove_mp_checkpoints(logger: Logger, workers: int, request: Request):
    logger.debug("removing MP worker checkpoints")
    for worker_id in range(workers):
        checkpoint_file = request.checkpoint_file_for_worker(worker_id, workers)
        if os.path.isfile(checkpoint_file):
            os.remove(checkpoint_file)


def remove_checkpoints(
    keep_checkpoints: bool,
    request: Request,
    workers: int,
    logger: Logger,
):
    """Remove checkpoint files after successful computation.

    Parameters
    ----------
    keep_checkpoints : bool
        If True, checkpoint files are kept and nothing is removed.
    request : Request
        Request configuration providing checkpoint file paths.
    workers : int
        Number of parallel workers (>1 indicates MP mode).
    logger : Logger
        Logger for debug messages.

    Notes
    -----
    The checkpoint file is only removed if:
    - keep_checkpoints is False
    - Checkpointing was enabled in the request
    - The checkpoint file exists on disk

    For MP mode (workers > 1), removes all worker checkpoint files and the
    main checkpoint file.  For MPI and serial mode, removes the single file.
    """
    if keep_checkpoints:
        return
    if not request.checkpoint:
        return

    mp_launched = workers > 1
    if mp_launched:
        _remove_mp_checkpoints(logger, workers, request)

    if os.path.isfile(request.checkpoint_file):
        logger.debug("removing checkpoint")
        os.remove(request.checkpoint_file)
