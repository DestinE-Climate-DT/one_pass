"""Functions to remove unnecessary attributes during continuous statistics.

These utilities clean up intermediate computation results that don't need to be
maintained between output periods for continuous statistics.
"""

from one_pass.options import StatKey
from one_pass.statistics.opa_statistics import OpaStatistics


def find_items_with_substr(obj, target_substring):
    """Find all instance attributes whose name contains a given substring.

    Parameters
    ----------
    obj : object
        Object whose ``__dict__`` to search.
    target_substring : str
        Substring to match in attribute names.

    Returns
    -------
    list of str
        Attribute names containing *target_substring*.
    """
    return [key for key in obj.__dict__ if target_substring in key]


def remove_attributes_continuous(statistics: OpaStatistics, stat: StatKey):
    """Clean up intermediate attributes for continuous statistics.

    For continuous statistics, removes attributes that are no longer needed after
    output but keeps essential cumulative data for the next computation cycle.

    Parameters
    ----------
    statistics : OpaStatistics
        Statistics instance to clean up.
    stat : StatKey
        The statistic type being computed.

    Notes
    -----
    This function selectively removes:
    - Final percentile/histogram arrays (keeping underlying TDigests)
    - Standard deviation (keeping variance for recomputation)
    - Finalized datasets after output

    These removals reduce memory usage while preserving the state needed for
    continued rolling computation.
    """
    if stat in (StatKey.PERCENTILE, StatKey.HISTOGRAM):
        matching_items = find_items_with_substr(statistics, "cum")
        for key in matching_items:
            if key != "_cumulative":
                setattr(statistics, key, None)

    if stat == StatKey.STD:
        setattr(statistics, "std_cum", None)

    if statistics.final_cum is not None:
        setattr(statistics, "final_cum", None)

    if stat == StatKey.HISTOGRAM:
        if statistics.final2_cum is not None:
            setattr(statistics, "final2_cum", None)
