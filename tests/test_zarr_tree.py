"""Crawling zarr datatrees on a posix file system."""

from pathlib import Path
from typing import List

import numpy as np
import pytest
import xarray as xr

from metadata_crawler.api.storage_backend import MetadataType, split_zarr_path
from metadata_crawler.backends.posix import PosixPath


def _level(ncell: int, ntime: int = 3) -> xr.Dataset:
    return xr.Dataset(
        {"pr": (("time", "cell"), np.ones((ntime, ncell), dtype="float32"))},
        coords={
            "time": np.arange(ntime).astype("datetime64[h]").astype("datetime64[ns]"),
            "cell": np.arange(ncell),
        },
        attrs={"project": "observations", "grid_id": f"healpix_n{ncell}"},
    )


@pytest.fixture(params=[True, False], ids=["consolidated", "plain"])
def tree(request: pytest.FixtureRequest, tmp_path: Path) -> Path:
    """``data/obs/cmorph.zarr`` with groups 30min/level_00..01 and day/level_00."""
    dt = xr.DataTree.from_dict(
        {
            "/": xr.Dataset(attrs={"title": "test"}),
            "/30min/level_00": _level(12),
            "/30min/level_01": _level(48),
            "/day/level_00": _level(12, 2),
        }
    )
    store = tmp_path / "data" / "obs" / "cmorph.zarr"
    dt.to_zarr(store, zarr_format=3, consolidated=request.param)
    (tmp_path / "data" / "obs" / "other.nc").write_bytes(b"")
    return store


async def _collect(backend: PosixPath, path: Path, pattern: str = "*") -> List[str]:
    out: List[MetadataType] = [i async for i in backend.rglob(str(path), pattern)]
    return sorted(i["path"] for i in out)


async def test_store_root_expands_to_groups(tree: Path) -> None:
    found = await _collect(PosixPath(), tree)
    assert found == [
        f"{tree}/30min/level_00",
        f"{tree}/30min/level_01",
        f"{tree}/day/level_00",
    ]


async def test_nested_store_is_found_and_expanded(tree: Path) -> None:
    found = await _collect(PosixPath(), tree.parent.parent, "*.*")
    assert f"{tree}/day/level_00" in found
    assert str(tree.parent / "other.nc") in found
    assert not any("zarr.json" in f or "/c/" in f for f in found)


async def test_search_path_inside_store(tree: Path) -> None:
    assert await _collect(PosixPath(), tree / "day") == [f"{tree}/day/level_00"]


async def test_group_path_opens_as_zarr(tree: Path) -> None:
    backend = PosixPath()
    path = (await _collect(backend, tree))[0]
    with backend.open_dataset(path) as dset:
        assert dset.attrs["grid_id"] == "healpix_n12"
        assert list(dset.data_vars) == ["pr"]


def test_split_zarr_path() -> None:
    assert split_zarr_path("s3://b/x.zarr/a/b") == ("s3://b/x.zarr", "a/b")
    assert split_zarr_path("/d/X.ZARR/") == ("/d/X.ZARR", "")
    assert split_zarr_path("/d/x.zarray") is None
    assert split_zarr_path("/d/x.nc") is None


@pytest.mark.parametrize("placeholder", ["__variable__", "__variables__"])
def test_variables_placeholder_in_globals(placeholder: str) -> None:
    """Both spellings (the docs use both) list the data variables only."""
    from metadata_crawler.api.config import DataSpecs

    out = DataSpecs(globals={"variable": placeholder}).extract_from_data(_level(12))
    assert out["variable"] == ["pr"]


@pytest.mark.parametrize("key", ["coord", "coords"])
def test_range_stat_accepts_coord_and_coords(key: str) -> None:
    """``coord`` (docs, nextgems dialect) and ``coords`` (model) both work."""
    from metadata_crawler.api.config import DataSpecs

    specs = DataSpecs(stats={"time": {"stat": "range", key: "time"}})
    out = specs.extract_from_data(_level(12))
    assert out["time"][0] == np.datetime64("1970-01-01T00")
    assert out["time"][1] == np.datetime64("1970-01-01T02")


def test_version_sort_key() -> None:
    from metadata_crawler.utils import version_sort_key

    names = ["x-wp10", "x-wp9", "x-wp1", "v20200101", "v20191231"]
    assert sorted(names, key=version_sort_key) == [
        "v20191231",
        "v20200101",
        "x-wp1",
        "x-wp9",
        "x-wp10",
    ]


def test_latest_by_version() -> None:
    from metadata_crawler.utils import latest_by_version

    pattern = r"-(?P<version>wp\d+)\.zarr$"
    paths = [
        "/d/a-v1-wp1.zarr",
        "/d/a-v1-wp2.zarr",
        "/d/a-v1-wp10.zarr",
        "/d/a-v2-wp1.zarr",
        "/d/other.zarr",
    ]
    assert latest_by_version(paths, pattern) == {
        "/d/a-v1-wp10.zarr",
        "/d/a-v2-wp1.zarr",
        "/d/other.zarr",
    }


def test_crawl_latest_by_version_in_name(tmp_path: Path) -> None:
    """Of stores that differ only in the -wpN suffix, only the highest is latest."""
    import gzip
    import json

    from metadata_crawler import add

    root = tmp_path / "data" / "ceres"
    for version in ("wp1", "wp2", "wp10"):
        ds = _level(12)
        ds.attrs.update(version=version)
        xr.DataTree.from_dict({"/": xr.Dataset(), "/1hr/level_00": ds}).to_zarr(
            root / f"ceres-ed4b-{version}.zarr", zarr_format=3
        )
    config = {
        "ceres": {
            "root_path": str(root),
            "drs_format": "versioned",
            "fs_type": "posix",
        },
        "drs_settings": {
            "dialect": {
                "versioned": {
                    "sources": ["data"],
                    "path_specs": {"version_pattern": r"-(?P<version>wp\d+)\.zarr$"},
                    "data_specs": {
                        "globals": {"project": "project", "version": "version"},
                        "var_attrs": {},
                    },
                }
            }
        },
    }
    cat = tmp_path / "cat.yaml"
    add(config, store=cat, catalogue_backend="jsonlines", data_set=["ceres"])
    rows = {
        name: [json.loads(line) for line in gzip.open(f"{cat}-{name}.json.gz")]
        for name in ("latest", "files")
    }
    assert sorted(r["version"] for r in rows["files"]) == ["wp1", "wp10", "wp2"]
    assert [r["version"] for r in rows["latest"]] == ["wp10"]
