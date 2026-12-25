"""The zarr fast path: datasets from the consolidated metadata of a store."""

import gzip
import json
from pathlib import Path
from typing import Any, Dict, Iterator, List

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from metadata_crawler.api import zarr_fast
from metadata_crawler.api.config import DRSConfig
from metadata_crawler.api.storage_backend import MetadataType
from metadata_crawler.backends.posix import PosixPath

GROUPS = ["1hr/level_00", "1hr/level_01", "day/level_00", "mon/level_00"]


def _level(ncell: int, freq: str, calendar: str) -> xr.Dataset:
    ntime = 4
    if calendar == "standard":
        time: Any = pd.date_range("2000-01-01", periods=ntime, freq=freq)
    else:
        time = xr.date_range(
            "2000-01-01", periods=ntime, freq=freq, calendar=calendar, use_cftime=True
        )
    data = np.arange(ntime * ncell, dtype="float64").reshape(ntime, ncell)
    ds = xr.Dataset(
        {
            "pr": (
                ("time", "cell"),
                data,
                {"units": "kg m-2 s-1", "long_name": "rain"},
            ),
            "tas": (("time", "cell"), data + 270, {"units": "K"}),
        },
        coords={
            "time": time,
            "cell": np.arange(ncell),
            "lat": ("cell", np.linspace(-10, 10, ncell)),
            "lon": ("cell", np.linspace(20, 40, ncell)),
            "name": ("cell", np.array([f"c{i}" for i in range(ncell)], dtype=object)),
            "short": ("cell", np.array([f"c{i}"[:2] for i in range(ncell)])),
        },
        attrs={"project": "test", "grid_id": f"healpix_n{ncell}", "_nc_hidden": 1},
    )
    ds["pr"].encoding.update(_FillValue=-999.0)
    ds["time"].encoding.update(units="hours since 2000-01-01", calendar=calendar)
    return ds


def _tree() -> xr.DataTree:
    return xr.DataTree.from_dict(
        {
            "/": xr.Dataset(attrs={"title": "test tree"}),
            "/1hr/level_00": _level(12, "h", "standard"),
            "/1hr/level_01": _level(48, "h", "standard"),
            "/day/level_00": _level(12, "D", "noleap"),
            "/mon/level_00": _level(12, "MS", "360_day"),
        }
    )


@pytest.fixture(params=[3, 2], ids=["v3", "v2"])
def store(request: pytest.FixtureRequest, tmp_path: Path) -> Iterator[Path]:
    """A consolidated zarr datatree ``data/obs-wp1.zarr``."""
    path = tmp_path / "data" / "obs-wp1.zarr"
    _tree().to_zarr(path, zarr_format=request.param, consolidated=True)
    yield path
    zarr_fast.clear_cache()


def _config(root: Path, fast: bool) -> Dict[str, Any]:
    return {
        "obs": {"root_path": str(root), "drs_format": "tree", "fs_type": "posix"},
        "drs_settings": {
            "index_schema": {
                "bbox": {"key": "bbox", "type": "float", "multi_valued": True},
                "units": {"key": "units", "type": "string"},
                "pr_max": {"key": "pr_max", "type": "float"},
            },
            "dialect": {
                "tree": {
                    "sources": ["data"],
                    "facets": {
                        "project": "project",
                        "variable": "variable",
                        "time": "time",
                        "time_frequency": "time_frequency",
                        "grid_id": "grid_id",
                        "bbox": "bbox",
                        "units": "units",
                        "pr_max": "pr_max",
                    },
                    "data_specs": {
                        "zarr_fast_path": fast,
                        "globals": {
                            "project": "project",
                            "grid_id": "grid_id",
                            "variable": "__variables__",
                        },
                        "var_attrs": {"units": {"var": "pr", "attr": "units"}},
                        "stats": {
                            "time": {"stat": "range", "coords": "time"},
                            "time_frequency": {"stat": "timedelta", "coords": "time"},
                            "bbox": {"stat": "bbox", "lat": "lat", "lon": "lon"},
                            "pr_max": {"stat": "max", "var": "pr"},
                        },
                    },
                }
            },
        },
    }


def _sorted_vars(row: Dict[str, Any]) -> Dict[str, Any]:
    """xarray.open_zarr does not keep the variable order: compare as sets."""
    return {**row, "variable": sorted(row["variable"])}


def _entries(store: Path) -> List[MetadataType]:
    return [MetadataType(path=f"{store}/{g}", metadata={}) for g in GROUPS]


def test_read_metadata_equals_slow_path(
    store: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fast = DRSConfig.load(_config(store.parent, True))
    slow = DRSConfig.load(_config(store.parent, False))
    calls: List[Any] = []
    orig = xr.open_zarr
    monkeypatch.setattr(
        xr, "open_zarr", lambda *a, **k: calls.append(a) or orig(*a, **k)
    )
    for entry in _entries(store):
        got = fast.read_metadata("obs", entry)
        assert calls == []  # the fast path was used
        assert got == _sorted_vars(slow.read_metadata("obs", entry))
        calls.clear()
        assert got["variable"] == ["pr", "tas"]
        assert got["units"] == ["kg m-2 s-1"]
    day = fast.read_metadata("obs", _entries(store)[2])
    assert day["time_frequency"] == ["day"]
    assert day["bbox"] == [20.0, 40.0, -10.0, 10.0]


def test_datasets_equal_slow_path(store: Path) -> None:
    backend = PosixPath()
    for group in GROUPS:
        path = f"{store}/{group}"
        with backend.open_dataset(path) as fast:
            with backend.open_dataset(path, zarr_fast_path=False) as slow:
                assert not fast.xindexes
                assert fast.attrs == slow.attrs
                assert "_nc_hidden" not in fast.attrs
                assert set(fast.data_vars) == set(slow.data_vars)
                assert set(fast.coords) == set(slow.coords)
                for name, var in slow.variables.items():
                    assert fast[name].dims == var.dims
                    assert fast[name].dtype == var.dtype
                    assert fast[name].attrs == var.attrs
                    np.testing.assert_array_equal(fast[name].values, var.values)
                sel = {"time": [0, 2], "cell": slice(1, 3)}
                np.testing.assert_array_equal(
                    fast["pr"].isel(sel).values, slow["pr"].isel(sel).values
                )
                points = {"time": xr.DataArray([0, 1]), "cell": xr.DataArray([1, 2])}
                np.testing.assert_array_equal(
                    fast["tas"].isel(points).values, slow["tas"].isel(points).values
                )


def test_crawl_equals_slow_path(store: Path, tmp_path: Path) -> None:
    from metadata_crawler import add

    rows = {}
    for fast in (True, False):
        cat = tmp_path / f"cat-{fast}.yaml"
        config = _config(store.parent, fast)
        # numpy scalars from min/max stats are not JSON serializable (yet)
        del config["drs_settings"]["dialect"]["tree"]["data_specs"]["stats"]["pr_max"]
        add(
            config,
            store=cat,
            catalogue_backend="jsonlines",
            data_set=["obs"],
        )
        rows[fast] = {
            name: sorted(
                (
                    _sorted_vars(json.loads(line))
                    for line in gzip.open(f"{cat}-{name}.json.gz")
                ),
                key=lambda r: r["file"],
            )
            for name in ("latest", "files")
        }
    assert len(rows[True]["files"]) == len(GROUPS)
    assert rows[True] == rows[False]


def test_only_used_arrays_are_read(
    store: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from zarr.storage import FsspecStore

    keys: List[str] = []
    orig = FsspecStore.get

    async def spy(self: Any, key: str, *args: Any, **kwargs: Any) -> Any:
        keys.append(key)
        return await orig(self, key, *args, **kwargs)

    monkeypatch.setattr(FsspecStore, "get", spy)
    with PosixPath().open_dataset(f"{store}/1hr/level_00") as dset:
        assert dset.attrs["project"] == "test"
        assert list(dset.data_vars) == ["pr", "tas"]
        assert dset["pr"].attrs["units"] == "kg m-2 s-1"
        dset["time"].values
    assert keys and all(k.startswith("1hr/level_00/time/") for k in keys)


def _fs() -> Any:
    import fsspec

    return fsspec.filesystem("file")


def test_large_array_is_read_by_chunks(
    store: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(zarr_fast, "ZARR_SMALL_ARRAY_BYTES", 0)
    with PosixPath().open_dataset(f"{store}/day/level_00") as dset:
        assert dset["time"].values[0].year == 2000
        np.testing.assert_array_equal(
            dset["pr"].isel(time=[0, 3]).values[:, 0], [0, 36]
        )


def test_metadata_is_cached_per_store(
    store: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    loads: List[str] = []
    orig = zarr_fast._load_zarr_root

    def spy(store_uri: str, fs: Any) -> Any:
        loads.append(store_uri)
        return orig(store_uri, fs)

    monkeypatch.setattr(zarr_fast, "_load_zarr_root", spy)
    zarr_fast.clear_cache()
    backend = PosixPath()
    for group in GROUPS:
        backend.open_dataset(f"{store}/{group}").close()
    assert backend.read_attr("project", f"{store}/1hr/level_00") == "test"
    assert backend.read_attr("pr.units", f"{store}/1hr/level_00") == "kg m-2 s-1"
    assert len(loads) == 1


def test_cache_is_bounded(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(zarr_fast, "ZARR_METADATA_CACHE_SIZE", 1)
    zarr_fast.clear_cache()
    loads: List[str] = []
    orig = zarr_fast._load_zarr_root

    def spy(store_uri: str, fs: Any) -> Any:
        loads.append(store_uri)
        return orig(store_uri, fs)

    monkeypatch.setattr(zarr_fast, "_load_zarr_root", spy)
    stores = []
    for name in ("a.zarr", "b.zarr"):
        path = tmp_path / name
        _level(12, "h", "standard").to_zarr(path, zarr_format=3, consolidated=True)
        stores.append(path)
    backend = PosixPath()
    for path in (stores[0], stores[0], stores[1], stores[0]):
        backend.open_dataset(str(path)).close()
    assert len(loads) == 3
    assert len(zarr_fast._zarr_roots) == 1
    zarr_fast.clear_cache()


def test_flat_store_root(tmp_path: Path) -> None:
    path = tmp_path / "flat.zarr"
    _level(12, "h", "standard").to_zarr(path, zarr_format=3, consolidated=True)
    with PosixPath().open_dataset(str(path)) as dset:
        assert list(dset.data_vars) == ["pr", "tas"]
        assert dset["time"].values[-1] == np.datetime64("2000-01-01T03")
    zarr_fast.clear_cache()


@pytest.mark.parametrize("zarr_format", [3, 2])
def test_fallback_without_consolidated_metadata(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, zarr_format: int
) -> None:
    path = tmp_path / "plain.zarr"
    _tree().to_zarr(path, zarr_format=zarr_format, consolidated=False)
    calls: List[Any] = []
    orig = xr.open_zarr
    monkeypatch.setattr(
        xr, "open_zarr", lambda *a, **k: calls.append(a) or orig(*a, **k)
    )
    with PosixPath().open_dataset(f"{path}/1hr/level_00") as dset:
        assert dset.attrs["project"] == "test"
    assert len(calls) == 1
    assert zarr_fast.zarr_root(f"file://{path}", _fs()) is None
    zarr_fast.clear_cache()


def test_fallback_on_error(store: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    def broken(*args: Any, **kwargs: Any) -> None:
        raise RuntimeError("broken")

    monkeypatch.setattr(
        "metadata_crawler.api.storage_backend.open_consolidated", broken
    )
    with PosixPath().open_dataset(f"{store}/1hr/level_00") as dset:
        assert "time" in dset.xindexes  # opened by xr.open_zarr


def test_fallback_for_unknown_group_and_non_zarr_path(
    store: Path, tmp_path: Path
) -> None:
    backend = PosixPath()
    with pytest.raises(KeyError):
        zarr_fast.open_consolidated(f"file://{store}", "no/such", _fs())
    with pytest.raises(Exception):
        backend.open_dataset(f"{store}/no/such")  # fast path fails, then xarray
    other = tmp_path / "nosuffix"
    _level(12, "h", "standard").to_zarr(other, zarr_format=3, consolidated=True)
    with backend.open_dataset(str(other), engine="zarr") as dset:
        assert "time" in dset.xindexes


def test_v3_group_metadata_forms() -> None:
    array = {"node_type": "array", "shape": [1]}
    flat = {
        "consolidated_metadata": {
            "metadata": {
                "a": {"node_type": "group", "attributes": {"x": 1}},
                "a/v": array,
                "a/b": {"node_type": "group"},
                "a/b/w": array,
            }
        }
    }
    group = zarr_fast._v3_group(flat, "a")
    assert group is not None
    assert group.attrs == {"x": 1}
    assert set(group.children) == {"v", "b"}
    assert zarr_fast._v3_group(flat, "a/v") is None
    assert zarr_fast._v3_group(flat, "c") is None
    nested = {
        "consolidated_metadata": {
            "metadata": {
                "a": {
                    "node_type": "group",
                    "consolidated_metadata": {
                        "metadata": {
                            "b": {
                                "node_type": "group",
                                "attributes": {"y": 2},
                                "consolidated_metadata": {"metadata": {"w": array}},
                            }
                        }
                    },
                }
            }
        }
    }
    deep = zarr_fast._v3_group(nested, "a/b")
    assert deep is not None
    assert deep.attrs == {"y": 2}
    assert set(deep.children) == {"w"}
    assert zarr_fast._v2_group({"metadata": {}}, "a") is None


def test_open_kws() -> None:
    from metadata_crawler.api.config import DataSpecs

    assert DataSpecs(read_kws={"a": 1}).open_kws == {"a": 1}
    assert DataSpecs(zarr_fast_path=False).open_kws == {"zarr_fast_path": False}


def test_lazy_array_indexers() -> None:
    from xarray.core.indexing import BasicIndexer, OuterIndexer, VectorizedIndexer

    values = np.arange(12).reshape(3, 4)
    array = zarr_fast._LazyZarrArray(lambda: values, values.shape, values.dtype)
    np.testing.assert_array_equal(array[BasicIndexer((slice(None), 1))], values[:, 1])
    np.testing.assert_array_equal(
        array[OuterIndexer((np.array([0, 2]), np.array([1, 3])))],
        values[np.ix_([0, 2], [1, 3])],
    )
    np.testing.assert_array_equal(
        array[VectorizedIndexer((np.array([0, 2]), np.array([1, 3])))],
        values[[0, 2], [1, 3]],
    )


def test_array_without_dimension_names() -> None:
    root = zarr_fast.ZarrRoot(
        store=None,  # type: ignore[arg-type]
        zarr_format=3,
        metadata={
            "consolidated_metadata": {
                "metadata": {"v": {"node_type": "array", "shape": [2]}}
            }
        },
    )
    with pytest.raises(KeyError):
        zarr_fast.ConsolidatedZarrStore(root, "").get_variables()
