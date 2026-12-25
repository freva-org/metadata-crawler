"""API for adding new storage backends via :py:class:`BasePath`."""

import abc
import asyncio
import json
import os
import pathlib
import re
import threading
from collections import deque
from getpass import getuser
from typing import (
    Any,
    AsyncIterator,
    ClassVar,
    Dict,
    List,
    Optional,
    Set,
    Tuple,
    TypedDict,
    Union,
    cast,
)

import h5netcdf
import xarray as xr
from pydantic import BaseModel, Field

from ..logger import logger
from .mixin import LookupMixin, PathMixin, TemplateMixin
from .zarr_fast import open_consolidated

_ZARR_STORE = re.compile(r"\.zarr?(?=/|$)", re.IGNORECASE)

MAX_ZARR_NODES = 100_000
"""Upper bound of groups visited when walking a store without consolidated metadata."""


def split_zarr_path(path: Union[str, pathlib.Path]) -> Optional[Tuple[str, str]]:
    """Split a path at or below a zarr store into (store, group).

    Parameters
    ^^^^^^^^^^
    path:
        Any path, e.g. ``/data/x.zarr/30min/level_10`` or ``s3://b/x.zarr``.

    Returns
    ^^^^^^^
    tuple[str, str] or None:
        The store path (ending in ``.zarr``/``.zar``) and the group path inside
        it (``""`` for the store root), or None if the path is not inside a
        zarr store.

    Examples
    ^^^^^^^^
    >>> split_zarr_path("/data/x.zarr/30min/level_10")
    ('/data/x.zarr', '30min/level_10')
    >>> split_zarr_path("/data/x.zarr")
    ('/data/x.zarr', '')
    >>> split_zarr_path("/data/x.nc") is None
    True
    """
    path = str(path)
    match = _ZARR_STORE.search(path)
    if match is None:
        return None
    return path[: match.end()], path[match.end() :].strip("/")


def _join(*parts: str) -> str:
    return "/".join(p.strip("/") for p in parts if p.strip("/"))


def _parent(key: str) -> str:
    return key.rpartition("/")[0]


def _array_groups_v3(node: Dict[str, Any], prefix: str = "") -> Optional[Set[str]]:
    """Get the groups holding arrays, from zarr v3 consolidated metadata.

    Keys can be flat (``a/b/var``) or nested (a group entry with its own
    ``consolidated_metadata``). Returns None if *node* has no consolidated
    metadata.
    """
    if node.get("node_type") == "array":
        return {prefix}
    consolidated = node.get("consolidated_metadata") or {}
    children = consolidated.get("metadata")
    if not isinstance(children, dict):
        return None
    groups: Set[str] = set()
    for key, child in children.items():
        if not isinstance(child, dict):
            continue
        full = _join(prefix, key)
        if child.get("node_type") == "array":
            groups.add(_parent(full))
        elif child.get("consolidated_metadata"):
            groups |= _array_groups_v3(child, full) or set()
    return groups


def _array_groups_v2(zmetadata: Dict[str, Any]) -> Set[str]:
    """Get the groups holding arrays, from zarr v2 consolidated metadata."""
    keys = (zmetadata.get("metadata") or {}).keys()
    arrays = [
        k[: -len(".zarray")].rstrip("/") for k in keys if k.split("/")[-1] == ".zarray"
    ]
    return {_parent(a) for a in arrays}


class MetadataType(TypedDict):
    """A dict representation of the metadata."""

    path: str
    metadata: Dict[str, Any]


class Metadata(BaseModel):
    """Meta data that is attached to each discovered path."""

    path: str
    metadata: Dict[str, Any] = Field(default_factory=dict)


class BasePath(abc.ABCMeta):
    """Every storage backend class should be of this type."""


class PathTemplate(abc.ABC, PathMixin, TemplateMixin, LookupMixin, metaclass=BasePath):
    """Base class for interacting with different storage systems.

    This class defines fundamental methods that should be implemented
    to retrieve information across different storage systems.

    Parameters
    ^^^^^^^^^^
    suffixes: List[str], default:  [".nc", ".girb", ".zarr", ".tar", ".hdf5"]
        A list of available file suffixes.

    Other Parameters
    ^^^^^^^^^^^^^^^^
    storage_options: Any
        Information needed to interact with the storage system.

    Attributes
    ^^^^^^^^^^
    _user : str
        Value of the ``DRS_STORAGE_USER`` env variable (defaults to current user)
    _pw : str
        a password passed by the ``DRS_STORAGE_PASSWD`` env variable
    suffixes: List[str]
        A list of available file suffixes.
    storage_options: Dist[str, Any]
        A dict with information needed to interact with the storage system.
    """

    _fs_type: ClassVar[Optional[str]]
    """Definition of the file system time for each implementation."""

    _lock = threading.RLock()

    def __init__(
        self, suffixes: Optional[List[str]] = None, **storage_options: Any
    ) -> None:

        self._user: str = os.environ.get("DRS_STORAGE_USER") or getuser()
        self._pw: str = os.environ.get("DRS_STORAGE_PASSWD") or ""
        self.suffixes = suffixes or [".nc", ".girb", ".zarr", ".tar", ".hdf5"]
        self.storage_options = cast(
            Dict[str, Any], self.render_templates(storage_options or {}, {})
        )
        self.set_static_from_nested()
        self.__post_init__()

    def __post_init__(self) -> None:
        """Call this method after the __init__ get called.

        If you need to assign any attributes redefine this method in your class.
        """

    async def close(self) -> None:
        """Close any open sessions."""

    async def read_bytes(self, path: str) -> Optional[bytes]:
        """Read a small object (e.g. zarr metadata) from the storage system.

        Parameters
        ^^^^^^^^^^
        path:
            Path of the object, in the form ``rglob`` works with.

        Returns
        ^^^^^^^
        bytes or None:
            The content, or None if the object does not exist.
        """
        fs, fs_path = self.get_fs_and_path(self.uri(path))
        try:
            return cast(bytes, await asyncio.to_thread(fs.cat_file, fs_path))
        except (FileNotFoundError, NotADirectoryError, IsADirectoryError):
            return None

    async def _read_zarr_json(self, path: str) -> Optional[Dict[str, Any]]:
        content = await self.read_bytes(path)
        if content is None:
            return None
        return cast(Dict[str, Any], json.loads(content))

    async def _zarr_node_type(self, path: str) -> Optional[str]:
        """``array``, ``group`` or None (no zarr node) for a v3 or v2 node."""
        meta = await self._read_zarr_json(f"{path}/zarr.json")
        if meta is not None:
            return cast(Optional[str], meta.get("node_type"))
        if await self.read_bytes(f"{path}/.zarray") is not None:
            return "array"
        if await self.read_bytes(f"{path}/.zgroup") is not None:
            return "group"
        return None

    async def _walk_zarr_groups(self, store: str, start: str = "") -> Set[str]:
        """Get the groups holding arrays, found by walking the group tree.

        For stores without consolidated metadata. Lists only group prefixes
        and reads one metadata object per child; it never lists the inside of
        an array (where the chunks are).
        """
        groups: Set[str] = set()
        queue = deque([start])
        visited = 0
        while queue and visited < MAX_ZARR_NODES:
            group = queue.popleft()
            visited += 1
            group_path = f"{store}/{group}" if group else store
            names = set()
            async for entry in self.iterdir(group_path):
                name = str(entry).rstrip("/").rpartition("/")[-1]
                if name and str(entry).rstrip("/") != group_path.rstrip("/"):
                    names.add(name)
            for name in sorted(names):
                child = _join(group, name)
                kind = await self._zarr_node_type(f"{store}/{child}")
                if kind == "array":
                    groups.add(group)
                elif kind == "group":
                    queue.append(child)
        if queue:
            logger.warning(
                "Stopped walking %s after %d groups: some may be missing",
                store,
                MAX_ZARR_NODES,
            )
        return groups

    async def zarr_groups(self, store: str, start: str = "") -> Optional[List[str]]:
        """Get the groups of a zarr store that hold arrays (each one is a dataset).

        Reads the consolidated metadata of the store root (zarr v3
        ``zarr.json``, else zarr v2 ``.zmetadata``); without it, walks the
        group tree. ``""`` stands for the store root (a flat store).

        Parameters
        ^^^^^^^^^^
        store:
            Path of the store (ending in ``.zarr``).
        start:
            Only return groups at or below this group path.

        Returns
        ^^^^^^^
        list[str] or None:
            Sorted group paths relative to the store, or None if the store
            has no readable zarr metadata.
        """
        groups: Optional[Set[str]] = None
        root = await self._read_zarr_json(f"{store}/zarr.json")
        if root is not None:
            groups = _array_groups_v3(root)
            if groups is None:
                groups = await self._walk_zarr_groups(store, start)
        else:
            zmeta = await self._read_zarr_json(f"{store}/.zmetadata")
            if zmeta is not None:
                groups = _array_groups_v2(zmeta)
            elif await self._zarr_node_type(store) is not None:
                groups = await self._walk_zarr_groups(store, start)
        if groups is None:
            return None
        if start:
            groups = {g for g in groups if g == start or g.startswith(start + "/")}
        return sorted(groups)

    async def zarr_entries(self, path: str) -> AsyncIterator[str]:
        """Expand a path at or below a zarr store into one path per dataset.

        A flat store yields the store path itself (as before); a datatree
        (groups with arrays below the root) yields ``<store>/<group>`` for
        every group that holds arrays. If the metadata cannot be read or no
        group holds arrays, the path is yielded as given.

        Parameters
        ^^^^^^^^^^
        path:
            A store path or a group path inside a store.

        Yields
        ^^^^^^
        str: Paths of the array-bearing groups.
        """
        split = split_zarr_path(path)
        if split is None:
            yield path
            return
        store, start = split
        try:
            groups = await self.zarr_groups(store, start)
        except Exception as error:
            logger.debug("Could not read zarr metadata of %s: %s", store, error)
            groups = None
        if not groups:
            yield path
            return
        for group in groups:
            yield f"{store}/{group}" if group else store

    def _open_zarr_consolidated(
        self, fs: Any, path: str, **read_kws: Any
    ) -> Optional[xr.Dataset]:
        """Open a zarr group from the consolidated metadata of its store.

        The fast path for zarr datasets: the root metadata of the store is
        read once per process and the dataset is built from it (see
        :func:`metadata_crawler.api.zarr_fast.open_consolidated`). No array
        is read when the dataset is opened; only the arrays whose values are
        used (e.g. ``time`` for a time range) are read, when they are used.

        Parameters
        ^^^^^^^^^^
        fs:
            The file system, from :meth:`get_fs_and_path`.
        path:
            Path of a zarr store or of a group inside a store, from
            :meth:`get_fs_and_path`.
        **read_kws:
            Keyword arguments passed to :func:`xarray.open_dataset`.

        Returns
        ^^^^^^^
        xarray.Dataset or None:
            The lazy dataset, or None if the path is not a zarr path, the
            store has no consolidated metadata or anything fails.
        """
        split = split_zarr_path(self.uri(path))
        if split is None:
            return None
        store_uri, group = split
        try:
            dset = open_consolidated(store_uri, group, fs, **read_kws)
            if dset is None:
                logger.debug("No consolidated metadata for %s", path)
            return dset
        except Exception as error:
            logger.debug("Zarr fast path failed for %s: %s", path, error)
            return None

    def open_dataset(
        self, path: str, *, zarr_fast_path: bool = True, **read_kws: Any
    ) -> Union[xr.Dataset, h5netcdf.core.File]:
        """Open a dataset with xarray.

        Parameters
        ^^^^^^^^^^
        path:
            Path to the object store / file name
        zarr_fast_path:
            Open zarr datasets from the consolidated metadata of their store
            (see :meth:`_open_zarr_consolidated`), if there is any.
        **read_kws:
            Keyword arguments passed to open the datasets.

        Returns
        ^^^^^^-
        xarray.Dataset:
            The xarray dataset.
        """
        fs, path = self.get_fs_and_path(path)

        def _get_engine(file_name: str) -> str:
            engines = {
                "grb": "cfgrib",
                "grib": "cfgrib",
                "gb": "gb",
                "nc": "h5netcdf",
                "nc4": "h5netcdf",
                "netcdf": "h5netcdf",
                "cdf": "h5netcdf",
                "hdf5": "h5netcdf",
                "h5": "h5netcdf",
                "zarr": "zarr",
                "zar": "zarr",
            }
            if split_zarr_path(file_name):
                return "zarr"
            suffix = file_name.rpartition(".")[-1]
            return engines.get(suffix, "")

        kwargs = {k: v for (k, v) in read_kws.items() if k != "engine"}
        engine = read_kws.get("engine", _get_engine(path) or None)

        if engine == "zarr":
            if zarr_fast_path:
                fast = self._open_zarr_consolidated(fs, path, **kwargs)
                if fast is not None:
                    return fast
            dset: xr.Dataset = xr.open_zarr(fs.get_mapper(self.uri(path)), **kwargs)
            return dset
        if fs.protocol[0] == "file" and engine == "h5netcdf":
            return h5netcdf.File(path)
        if fs.protocol[0] == "file":
            return xr.open_mfdataset(path, engine=engine, **kwargs)
        with fs.open(self.uri(path), "rb") as stream:
            return xr.open_dataset(stream, engine=engine, **kwargs)

    def read_attr(
        self, attribute: str, path: Union[str, pathlib.Path], **read_kws: Any
    ) -> Any:
        """Get a metadata attribute from a datastore object.

        Parameters
        ^^^^^^^^^^
        attr: The attribute that is queried can be of the form of
              <attribute>, <variable>.<attribute>, <attribute>,
              <variable>.<attribute>
        path: Path to the object store / file path
        read_kws: Keyword arguments for opening the datasets.

        Returns
        ^^^^^^^
        str: Metadata from the data.
        """
        with self.open_dataset(str(path), **read_kws) as dset:
            if "." not in attribute:
                return dset.attrs[attribute]
            var, _, attr = attribute.partition(".")
            return dset[var].attrs[attr]

    @abc.abstractmethod
    async def is_dir(self, path: Union[str, pathlib.Path]) -> bool:
        """Check if a given path is a directory object on the storage system.

        Parameters
        ^^^^^^^^^^
        path : str, pathlib.Path
            Path of the object store

        Returns
        ^^^^^^-
        bool: True if path is dir object, False if otherwise or doesn't exist
        """

    @abc.abstractmethod
    async def is_file(self, path: Union[str, pathlib.Path]) -> bool:
        """Check if a given path is a file object on the storage system.

        Parameters
        ^^^^^^^^^^
        path:
            Path of the object store

        Returns
        ^^^^^^^
        bool:
            True if path is file object, False if otherwise or doesn't exist
        """
        ...  # pragma: no cover

    @abc.abstractmethod
    async def iterdir(
        self,
        path: Union[str, pathlib.Path],
    ) -> AsyncIterator[str]:
        """Get all sub directories from a given path.

        Parameters
        ^^^^^^^^^^
        path:
            Path of the object store

        Yields
        ^^^^^^
        str:
            1st level sub directory
        """
        yield ""  # pragma: no cover

    @abc.abstractmethod
    async def rglob(
        self, path: Union[str, pathlib.Path], glob_pattern: str = "*"
    ) -> AsyncIterator[MetadataType]:
        """Search recursively for paths matching a given glob pattern.

        Parameters
        ^^^^^^^^^^
        path:
            Path of the object store
        glob_pattern: str
            Pattern that the target files must match

        Yields
        ^^^^^^
        MetadataType: Path of the object store that matches the glob pattern.
        """
        yield MetadataType(path="", metadata={})  # pragma: no cover

    def fs_type(self, path: Union[str, pathlib.Path]) -> str:
        """Define the file system type."""
        return self._fs_type or ""

    @abc.abstractmethod
    def path(self, path: Union[str, pathlib.Path]) -> str:
        """Get the full path (including any schemas/netlocs).

        Parameters
        ^^^^^^^^^^
        path:
            Path of the object store

        Returns
        ^^^^^^^
        str:
            URI of the object store
        """
        ...  # pragma: no cover

    @abc.abstractmethod
    def uri(self, path: Union[str, pathlib.Path]) -> str:
        """Get the uri of the object store.

        Parameters
        ^^^^^^^^^^
        path:
            Path of the object store

        Returns
        ^^^^^^^
        str:
            URI of the object store
        """
        ...  # pragma: no cover
