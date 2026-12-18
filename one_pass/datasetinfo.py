from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional, Mapping, Any, Union

import numpy as np
from numpy.typing import NDArray
import xarray as xr


@dataclass
class DatasetInfo:
    """Class that stores information about the incoming data.

    Attributes
    ----------
    spacial_shape : tuple, optional
        Dimensions of the incoming xarray data compressed to 1 in the time dimension.
        Used for re-sizing statistics that need to be flattened.
    spacial_size : int, optional
        Total size of the flattened incoming xarray data. Calculated as the
        multiplication of spacial_shape elements.
    datavar_attr : dict, optional
        Attributes of the incoming data for the underlying xr.DataArray
        corresponding to the variable of interest.
    dataset_attr : dict, optional
        If the incoming data is an xr.Dataset, this stores the attributes
        of the overall dataset to pass back to the final statistic.
    filename : str, optional
        Filename used when data is appended (i.e., output_freq > stat_freq).
        Corresponds to the timestamp of the first piece of data in the final
        appended statistic. Used in the final file name.
    mask : NDArray or xr.DataArray or None
        Spatial mask for the statistics computation.

        * Before ``OpaStatistics.initialize`` is called this may be a plain
          boolean ``NDArray`` (when loaded from a ``.npy`` file) or an
          ``xr.DataArray`` with ``lat``/``lon`` coordinates (when loaded from
          a ``.nc`` file).
        * After ``OpaStatistics.initialize`` it is **always** an
          ``xr.DataArray`` (or ``None`` if no mask was provided).  The
          initializer converts a raw ``NDArray`` mask into a ``DataArray``
          by attaching the data coordinates, and validates the coordinates of
          a ``DataArray`` mask against the incoming data.

        Masked-out (``False``) positions receive ``NaN`` / ``0`` in the final
        output.
    """

    spacial_shape: Optional[tuple] = None
    spacial_size: Optional[int] = None
    datavar_attr: Optional[Mapping[str, Any]] = field(default_factory=dict)
    dataset_attr: Optional[Mapping[str, Any]] = field(default_factory=dict)
    filename: Optional[str] = None
    mask: Optional[Union[NDArray, xr.DataArray]] = None

    @classmethod
    def from_mask(cls, path: Path):
        """Initialize DatasetInfo from a mask file (.npy or .nc).

        Dispatches to the appropriate loader based on the file extension.

        Parameters
        ----------
        path : str or Path
            Path to the mask file. Supported formats:

            * ``.npy``  – NumPy boolean array of shape ``(lat, lon)``.
              ``mask`` is stored as a plain ``NDArray`` and will be enriched
              with data coordinates inside ``OpaStatistics.initialize``.
            * ``.nc``   – NetCDF file that must contain a ``mask`` variable
              with ``lat`` and ``lon`` as its two dimensions.
              ``mask`` is stored directly as an ``xr.DataArray``.

        Returns
        -------
        DatasetInfo
            Populated instance with ``spacial_shape``, ``spacial_size``,
            and ``mask`` set appropriately for the given file type.

        Raises
        ------
        ValueError
            If the file extension is not recognised, or if a .nc mask file
            fails content validation.
        """
        path = Path(path)
        ext = path.suffix.lower()

        if ext == ".npy":
            mask = _load_mask_npy(path)
            # spacial_shape follows the convention of including time=1 as first dim
            spacial_shape = (1, *mask.shape)
            spacial_size = int(np.count_nonzero(mask))
            return cls(
                spacial_shape=spacial_shape, spacial_size=spacial_size, mask=mask
            )

        elif ext == ".nc":
            mask = _load_mask_nc(path)  # xr.DataArray
            spacial_shape = (1, *mask.shape)
            spacial_size = int(np.count_nonzero(mask.values))
            return cls(
                spacial_shape=spacial_shape, spacial_size=spacial_size, mask=mask
            )

        else:
            raise ValueError(
                f"Unsupported mask file extension '{ext}'. " "Expected '.npy' or '.nc'."
            )


def _load_mask_npy(path: Path) -> NDArray:
    """Load a mask from a .npy file.

    Parameters
    ----------
    path : Path
        Path to the .npy file.

    Returns
    -------
    NDArray
        Boolean mask array.
    """
    return np.load(path).astype(bool)


def _load_mask_nc(path: Path) -> xr.DataArray:
    """Load a mask from a .nc file, returning a coordinate-aware DataArray.

    The NetCDF file must satisfy the following requirements:

    * It must contain a variable named ``mask``.
    * The ``mask`` variable must have ``lat`` and ``lon`` as its dimensions
      (both must be present).
    * Values must be castable to boolean (0/1 integers or booleans).

    Parameters
    ----------
    path : Path
        Path to the .nc file.

    Returns
    -------
    xr.DataArray
        The mask DataArray with lat/lon coordinates cast to bool.

    Raises
    ------
    ValueError
        If the file does not contain a ``mask`` variable, or if the variable
        is missing the required ``lat`` or ``lon`` dimensions.
    """
    ds = xr.load_dataset(path, engine="netcdf4")

    if "mask" not in ds:
        raise ValueError(
            f"Mask file '{path}' does not contain a 'mask' variable. "
            f"Found variables: {list(ds.data_vars)}"
        )

    mask_da = ds["mask"]

    for dim in ("lat", "lon"):
        if dim not in mask_da.dims:
            raise ValueError(
                f"Mask variable in '{path}' is missing required dimension '{dim}'. "
                f"Found dimensions: {list(mask_da.dims)}"
            )

    return mask_da.astype(bool)
