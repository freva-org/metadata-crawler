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


def test_array_groups_v3_edge_cases() -> None:
    from metadata_crawler.api.storage_backend import _array_groups_v3

    assert _array_groups_v3({"node_type": "array"}, "a/b") == {"a/b"}
    node = {
        "consolidated_metadata": {
            "metadata": {"junk": 1, "g/v": {"node_type": "array"}}
        }
    }
    assert _array_groups_v3(node) == {"g"}


def _plain_v3_store(path: Path) -> Path:
    """A zarr v3 store without consolidated metadata: a/v and a/b/w."""
    import zarr

    root = zarr.open_group(path, mode="w", zarr_format=3)
    group = root.create_group("a")
    group.create_array("v", shape=(2,), dtype="f4")
    group.create_group("b").create_array("w", shape=(2,), dtype="f4")
    return path


async def test_walk_without_consolidated_v3(tmp_path: Path) -> None:
    store = _plain_v3_store(tmp_path / "plain.zarr")
    assert await PosixPath().zarr_groups(str(store)) == ["a", "a/b"]


async def test_walk_v2_without_consolidated(tmp_path: Path) -> None:
    store = tmp_path / "v2.zarr"
    xr.DataTree.from_dict({"/": xr.Dataset(), "/g/level_00": _level(12)}).to_zarr(
        store, zarr_format=2, consolidated=False
    )
    assert not (store / ".zmetadata").exists()
    assert await PosixPath().zarr_groups(str(store)) == ["g/level_00"]


async def test_walk_stops_at_node_limit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from metadata_crawler.api import storage_backend

    store = _plain_v3_store(tmp_path / "plain.zarr")
    monkeypatch.setattr(storage_backend, "MAX_ZARR_NODES", 1)
    assert await PosixPath().zarr_groups(str(store)) == []


async def test_base_read_bytes(tmp_path: Path) -> None:
    from metadata_crawler.api.storage_backend import PathTemplate

    (tmp_path / "x.json").write_bytes(b"{}")
    backend = PosixPath()
    assert await PathTemplate.read_bytes(backend, str(tmp_path / "x.json")) == b"{}"
    assert await PathTemplate.read_bytes(backend, str(tmp_path / "no.json")) is None


def test_metadata_from_path_of_zarr_group(tree: Path) -> None:
    from metadata_crawler.api.config import DRSConfig

    config = DRSConfig.load(
        {
            "obs": {
                "root_path": str(tree.parent),
                "drs_format": "plain",
                "fs_type": "posix",
            },
            "drs_settings": {"dialect": {"plain": {"sources": ["data"]}}},
        }
    )
    data = config._metadata_from_path(f"{tree}/30min/level_00", "obs")
    assert data["zarr_group"] == "30min/level_00"


class _Response:
    def __init__(self, status: int) -> None:
        self.status = status

    async def __aenter__(self) -> "_Response":
        return self

    async def __aexit__(self, *args: object) -> None:
        return None

    async def read(self) -> bytes:
        return b"content"


class _Session:
    """Fake aiohttp session answering with the given statuses in turn."""

    def __init__(self, statuses: List[int]) -> None:
        self.statuses = statuses

    async def __aenter__(self) -> "_Session":
        return self

    async def __aexit__(self, *args: object) -> None:
        return None

    def get(self, url: str, headers: object = None) -> _Response:
        return _Response(self.statuses.pop(0))


@pytest.mark.parametrize(
    "statuses, result",
    [([200], b"content"), ([404], None), ([401, 200], b"content"), ([401, 401], None)],
)
async def test_swift_read_bytes(
    monkeypatch: pytest.MonkeyPatch, statuses: List[int], result: object
) -> None:
    from metadata_crawler.backends import swift

    backend = swift.SwiftPath(
        os_storage_url="http://swift/v1/AUTH_test/cont", os_password="pw"
    )
    logons: List[bool] = []

    async def logon() -> None:
        logons.append(True)

    expected_logons = statuses.count(401)
    monkeypatch.setattr(backend, "logon", logon)
    monkeypatch.setattr(swift.aiohttp, "ClientSession", lambda: _Session(statuses))
    assert await backend.read_bytes("cont/x.zarr/zarr.json") == result
    assert len(logons) == expected_logons


async def test_swift_read_bytes_error(monkeypatch: pytest.MonkeyPatch) -> None:
    from metadata_crawler.backends import swift

    backend = swift.SwiftPath(os_storage_url="http://swift/v1/AUTH_test/cont")
    monkeypatch.setattr(swift.aiohttp, "ClientSession", lambda: _Session([500]))
    with pytest.raises(RuntimeError):
        await backend.read_bytes("cont/x.zarr/zarr.json")


async def test_swift_rglob_expands_zarr(monkeypatch: pytest.MonkeyPatch) -> None:
    from metadata_crawler.backends.swift import SwiftPath

    backend = SwiftPath(os_storage_url="http://swift/v1/AUTH_test/cont")

    async def entries(path: str):  # type: ignore[no-untyped-def]
        for group in ("1hr/level_00", "1hr/level_01"):
            yield f"{path}/{group}"

    monkeypatch.setattr(backend, "zarr_entries", entries)
    found = [m["path"] async for m in backend.rglob("cont/x.zarr/")]
    assert [f.rpartition("x.zarr/")[-1] for f in found] == [
        "1hr/level_00",
        "1hr/level_01",
    ]
