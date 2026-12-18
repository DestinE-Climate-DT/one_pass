"""Module for handling raw data passthrough without statistical aggregation."""

import os
import xarray as xr

from one_pass.saving.create_file_names import create_raw_file_name
from one_pass.statistics.finalize import get_now_str


def save_raw_output_nc(
    dm_raw: xr.Dataset,
    filename: str,
    variable: str,
    save_filepath: str,
    convert_to_float32: bool = False,
):
    """Save raw data to NetCDF file.

    Parameters
    ----------
    dm_raw : xr.Dataset
        Raw data with modified attributes to be saved.
    filename : str
        Base filename for the output file.
    variable : str
        Variable name, included in the output filename.
    save_filepath : str
        Directory path in which to write the file.
    convert_to_float32 : bool, optional
        Downcast float64 variables to float32 before writing.
    """
    file_name = os.path.join(
        save_filepath,
        f"{filename}_{variable}_raw_data.nc",
    )

    if convert_to_float32:
        for var_name in dm_raw.data_vars:
            if dm_raw[var_name].dtype == "float64":
                dm_raw[var_name] = dm_raw[var_name].astype("float32")

    dm_raw.to_netcdf(path=file_name, mode="w")
    dm_raw.close()


def assign_new_attributes(dataset_attr: dict, datavar_attr: dict, new_attr_str: str):
    """Update metadata dictionaries with new history attribute string.

    Modifies both dataset-level and variable-level attributes in place,
    appending new history information.

    Parameters
    ----------
    dataset_attr : dict
        Dataset-level attributes dictionary (modified in place).
    datavar_attr : dict
        Variable-level attributes dictionary (modified in place).
    new_attr_str : str
        History string to append to both attribute dictionaries.
    """
    # update attributes for the Dataset
    hist = dataset_attr.get("history", "")
    # check that there is a new line at the end of the current history
    # but won't make a new line of the current field is empty
    if not hist.endswith("\n") and hist != "":
        hist += "\n"
    hist += new_attr_str
    dataset_attr.update({"history": hist})

    # update attributes for the data variable
    hist = datavar_attr.get("history", "")
    # check that there is a new line at the end of the current history
    # but won't make a new line of the current field is empty
    if not hist.endswith("\n") and hist != "":
        hist += "\n"
    hist += new_attr_str
    datavar_attr.update({"history": hist})


def update_raw_data_attributes(variable: str, data_source: xr.DataArray) -> xr.Dataset:
    """Add OPA metadata to raw data and convert to Dataset format.

    Parameters
    ----------
    variable : str
        Name of the variable being processed.
    data_source : xr.DataArray
        Input raw data to process.

    Returns
    -------
    xr.Dataset
        Dataset containing the raw data with updated history metadata.
    """
    str_date_time = get_now_str()
    new_attr_str = str(
        str_date_time
        + " raw data at native temporal resolution saved by one_pass algorithm\n"
    )

    dataset_attrs = data_source.attrs.copy()
    try:
        data_source = data_source[variable]
        data_var_attrs = data_source.attrs.copy()
        assign_new_attributes(dataset_attrs, data_var_attrs, new_attr_str)
        data_source = data_source.assign_attrs(data_var_attrs)
        dm = data_source.to_dataset(dim=None, name=opa.request.variable)
        dm = dm.assign_attrs(dataset_attrs)
    except KeyError:
        data_var_attrs = dataset_attrs.copy()
        assign_new_attributes(dataset_attrs, data_var_attrs, new_attr_str)
        data_source = data_source.assign_attrs(dataset_attrs)
        dm = data_source.to_dataset(dim=None, name=data_source.name)
        dm = dm.assign_attrs(dataset_attrs)

    return dm


def check_raw(
    data_source: xr.DataArray,
    variable: str,
    save: bool,
    save_filepath: str,
    as_float32: bool,
) -> xr.Dataset:
    """Process raw data without statistical computation.

    Called when the user requests stat='raw'. Instead of computing statistics,
    this function saves the incoming data with its original time dimension
    and updated metadata attributes.

    Parameters
    ----------
    data_source : xr.DataArray
        Incoming raw data to be processed and optionally saved.
    variable : str
        Name of the variable being processed.
    save : bool
        Whether to write the output to disk.
    save_filepath : str
        Directory path for saving the output file.
    as_float32 : bool
        Whether to downcast float64 variables to float32.

    Returns
    -------
    xr.Dataset
        Raw data converted to Dataset format with updated attributes.
    """
    filename = create_raw_file_name(data_source)
    dm_raw = update_raw_data_attributes(variable, data_source)

    if save:
        save_raw_output_nc(
            dm_raw,
            filename,
            variable,
            save_filepath,
            convert_to_float32=as_float32,
        )

    return dm_raw
