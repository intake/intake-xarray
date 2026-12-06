# -*- coding: utf-8 -*-
import numpy as np
import os
import pytest

from intake import open_catalog


@pytest.fixture
def catalog1():
    path = os.path.dirname(__file__)
    return open_catalog(os.path.join(path, 'data', 'catalog.yaml'))


def test_catalog(catalog1, dataset):
    source = catalog1['xarray_source'].get()
    ds = source.read()

    assert ds.dims == dataset.dims
    assert np.all(ds.temp == dataset.temp)
    assert np.all(ds.rh == dataset.rh)


def test_import_error(mock_import_xarray, catalog1):
    s = catalog1['xarray_source']()  # this is OK
    with pytest.raises(ImportError):
        s.discover()


def test_catalog_user_parameters(tmp_path):
    """Regression test for intake/intake-xarray#150."""
    from datetime import datetime

    import xarray as xr

    from intake_xarray.netcdf import NetCDFSource

    xr.Dataset({"v": ("x", [1, 2])}).to_netcdf(
        tmp_path / "sample_1.nc", engine="scipy"
    )
    xr.Dataset({"v": ("x", [10, 20])}).to_netcdf(
        tmp_path / "sample_2.nc", engine="scipy"
    )
    base = str(tmp_path).replace(os.sep, "/")
    cat_file = tmp_path / "catalog.yml"
    cat_file.write_text(
        f"""
metadata:
  version: 1
sources:
  dated_netcdf:
    driver: intake_xarray.netcdf.NetCDFSource
    args:
      urlpath: "/data/{{{{ date.strftime('%Y/%m/%Y%m%d') }}}}.nc"
      chunks: {{}}
    parameters:
      date:
        description: Date of data
        default: '2025-01-01T00:00:00'
        type: datetime
  example_netcdf:
    driver: intake_xarray.netcdf.NetCDFSource
    args:
      urlpath: "{base}/sample_{{{{ num }}}}.nc"
    parameters:
      num:
        description: Sample file index
        default: 1
        type: int
  multi_param_zarr:
    driver: intake_xarray.xzarr.ZarrSource
    args:
      urlpath: "/data/{{{{ region }}}}/{{{{ year }}}}.zarr"
    parameters:
      region:
        description: Region code
        default: us
        type: str
      year:
        description: Year
        default: 2025
        type: int
""",
        encoding="utf-8",
    )

    cat = open_catalog(str(cat_file))
    default_src = cat.dated_netcdf
    assert default_src.reader.data.url == "/data/2025/01/20250101.nc"

    # Passing a user parameter re-renders urlpath via call/get/configure_new
    param_src = cat.dated_netcdf(date=datetime(2024, 1, 1))
    assert param_src is not default_src
    assert param_src.reader.data.url == "/data/2024/01/20240101.nc"

    get_src = cat.dated_netcdf.get(date=datetime(2023, 6, 15))
    assert get_src.reader.data.url == "/data/2023/06/20230615.nc"

    cfg_src = cat.dated_netcdf.configure_new(date=datetime(2022, 12, 31))
    assert cfg_src.reader.data.url == "/data/2022/12/20221231.nc"

    # End-to-end read reflects the overridden parameter
    ds1 = cat.example_netcdf.read()
    ds2 = cat.example_netcdf(num=2).read()
    assert ds1["v"].values.tolist() == [1, 2]
    assert ds2["v"].values.tolist() == [10, 20]

    # Chained user parameter overrides work across adapter subclasses
    zarr_src = cat.multi_param_zarr(region="eu")(year=2024)
    assert zarr_src.reader.data.url == "/data/eu/2024.zarr"

    # Standalone source supports reconfiguring init kwargs
    standalone = NetCDFSource("/data/a.nc", chunks={})
    reconfigured = standalone(urlpath="/data/b.nc")
    assert reconfigured.reader.data.url == "/data/b.nc"
    assert standalone() is standalone
