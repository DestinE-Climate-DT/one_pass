"""Module for all the functions releated to the bias correction
digest files. The bias-correction requires 3 outputs as opposed to
1 for the other statistics. It requires raw data, daily aggregates
and t-digest objects that include the daily aggregations for each month.
This module includes all the functions for the monthly t-digest objects.
There will be one file for each month, where each grid cell contains a
t-digest. These digests are updated with the daily aggregation, either
a mean or sum depending on the variable."""

import logging
import os
from datetime import datetime
import numpy as np


try:
    from bias_corr import bias_adjust as run
except ImportError:
    run = None

logger = logging.getLogger(__name__)

_BIAS_ADJUST_STREAMING_DETREND_DOC = (
    "https://gitlab.earth.bsc.es/digital-twins/de_340-3/bias_adjustment"
)


def bias_adjust(data, request):
    """
    Bias adjust data.

    Parameters
    ----------
    data : xr.DataArray
        data to be adjusted
    request : Request
        OPA request with the bias adjustment configuration

    Returns
    -------
    xr.DataArray
        adjusted data

    Raises
    ------
    ImportError
        If bias_corr package is not installed.
    """
    if not request.bias_adjust:
        return data
    if run is None:
        raise ImportError("OPA: 'bias_corr' package not found.")
    if request.ba_detrend:
        logger.warning(
            "bias_adjust with ba_detrend=True in One_Pass uses streaming mode; "
            "see bias_corr README 'Streaming data and detrending' (%s).",
            _BIAS_ADJUST_STREAMING_DETREND_DOC,
        )
    # If ba_reference_dir contains a 'mask.npy' file, it is assumed to be the mask
    # that the reference files was computed with. Otherwise, assume that the reference
    # files were computed with no mask.
    mask_path = os.path.join(request.ba_reference_dir, "mask.npy")
    if os.path.isfile(mask_path):
        mask = np.load(mask_path)
    else:
        mask = None
    evaluate = request.ba_cluster
    return run(
        data=data.load(),
        tdigest_ref=request.ba_reference_dir,
        tdigest_model=os.path.join(request.save_filepath, "ba"),
        lower_threshold=request.ba_lower_threshold,
        non_negative=request.ba_non_negative,
        agg_meth=request.ba_agg_method,
        evaluate=evaluate,
        proceed=False,
        stream=True,
        in_mask=mask,
        future_meth=request.ba_future_method,
        future_start_date=datetime.fromisoformat(request.ba_future_start_date),
        future_weight=request.ba_future_weight,
        detrend=request.ba_detrend,
        detrend_skip_years=request.ba_detrend_skip_years,
        detrend_method=request.ba_detrend_method,
        detrend_start_year=request.ba_detrend_start_year,
        detrend_slope_file=request.ba_detrend_slope_file,
        transform_method=request.ba_transform_method,
        ref_trend_year=request.ba_ref_trend_year,
        correct_dry_days=request.ba_correct_dry_days,
        future_dry_day_weight=request.ba_future_dry_day_weight,
        dry_day_criteria=request.ba_dry_day_criteria,
        min_wet_fraction=request.ba_min_wet_fraction,
        max_dry_day_factor=request.ba_max_dry_day_factor,
        max_output=request.ba_max_output,
        cluster=request.ba_cluster,
    )
