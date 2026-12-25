"""Open zarr groups from the consolidated metadata of their store.

A zarr datatree can hold thousands of groups, each one a catalogue entry.
Opening every group with :func:`xarray.open_zarr` reads the root metadata of
the store again, parses the metadata of every array and builds an index for
every dimension coordinate (reading it). Here the root metadata is read once
per process and store, and a group is opened as a lazy dataset built from it:
no array is read until its values are used, e.g. ``time`` for a time range.
The attributes, dimensions and CF decoding are the ones of xarray's zarr
backend.
"""

from __future__ import annotations

import copy
import json
import os
import threading
from collections import OrderedDict
from typing import Any, Callable, Dict, NamedTuple, Optional, Tuple, cast

import numpy as np
import xarray as xr
import zarr
from xarray.backends import AbstractDataStore, BackendArray
from xarray.backends.zarr import FillValueCoder, ZarrArrayWrapper
from xarray.core.indexing import (
    LazilyIndexedArray,
    NumpyIndexingAdapter,
    OuterIndexer,
    VectorizedIndexer,
)
from zarr.abc.store import Store
from zarr.core.array import AsyncArray
from zarr.storage import FsspecStore, StorePath

ZARR_METADATA_CACHE_SIZE = 4
"""Number of zarr stores whose consolidated metadata is kept per process."""

ZARR_SMALL_ARRAY_BYTES = 16 * 2**20
"""Arrays up to this size are read whole (all chunks at once) when used."""

_NUMERIC_V3 = {
    "bool",
    "int8",
    "int16",
    "int32",
    "int64",
    "uint8",
    "uint16",
    "uint32",
    "uint64",
    "float16",
    "float32",
    "float64",
    "complex64",
    "complex128",
}
"""zarr v3 data types whose numpy dtype has the same name."""


class ZarrRoot(NamedTuple):
    """The consolidated metadata of a zarr store and a store to read data."""

    store: Store
    zarr_format: int
    metadata: Dict[str, Any]


_zarr_roots: OrderedDict[Tuple[int, str], Optional[ZarrRoot]] = OrderedDict()
_zarr_roots_lock = threading.Lock()


def _read_json(fs: Any, path: str) -> Optional[Dict[str, Any]]:
    try:
        return cast(Dict[str, Any], json.loads(fs.cat_file(path)))
    except FileNotFoundError:
        return None


def _load_zarr_root(store_uri: str, fs: Any) -> Optional[ZarrRoot]:
    """Read the consolidated metadata of a store, None if there is none."""
    root = _read_json(fs, f"{store_uri}/zarr.json")
    zarr_format = 3
    if root is None:
        root = _read_json(fs, f"{store_uri}/.zmetadata")
        zarr_format = 2
        if root is None or not isinstance(root.get("metadata"), dict):
            return None
    elif not isinstance(
        (root.get("consolidated_metadata") or {}).get("metadata"), dict
    ):
        return None
    store = FsspecStore.from_mapper(fs.get_mapper(store_uri), read_only=True)
    return ZarrRoot(store=store, zarr_format=zarr_format, metadata=root)


def zarr_root(store_uri: str, fs: Any) -> Optional[ZarrRoot]:
    """Get the (cached) consolidated metadata of a zarr store.

    The consolidated metadata (v3 ``zarr.json``, v2 ``.zmetadata``) is read
    once per process and store. The cache holds
    :data:`ZARR_METADATA_CACHE_SIZE` stores; stores without consolidated
    metadata are remembered as None.

    Parameters
    ^^^^^^^^^^
    store_uri:
        URI of the store root, e.g. ``s3://bucket/x.zarr``.
    fs:
        The fsspec file system to read the store with.

    Returns
    ^^^^^^^
    ZarrRoot or None:
        The metadata and a store to read arrays from, or None if the store
        has no consolidated metadata.
    """
    key = (os.getpid(), store_uri)
    with _zarr_roots_lock:
        if key in _zarr_roots:
            _zarr_roots.move_to_end(key)
            return _zarr_roots[key]
    root = _load_zarr_root(store_uri, fs)
    with _zarr_roots_lock:
        _zarr_roots[key] = root
        while len(_zarr_roots) > ZARR_METADATA_CACHE_SIZE:
            _zarr_roots.popitem(last=False)
    return root


def clear_cache() -> None:
    """Forget all cached store metadata of this process."""
    with _zarr_roots_lock:
        _zarr_roots.clear()


class _Group(NamedTuple):
    attrs: Dict[str, Any]
    children: Dict[str, Dict[str, Any]]


def _v3_group(root: Dict[str, Any], group: str) -> Optional[_Group]:
    """Get the attributes and direct children of a group (zarr v3).

    Works with flat (``a/b/var``) and nested consolidated metadata.
    """
    node, rest = root, group
    while rest:
        children = (node.get("consolidated_metadata") or {}).get("metadata") or {}
        if rest in children:
            target = children[rest]
            if target.get("node_type") != "group":
                return None
            if (target.get("consolidated_metadata") or {}).get("metadata"):
                node = target
                break
            prefix = rest + "/"
            direct = {
                k[len(prefix) :]: v
                for k, v in children.items()
                if k.startswith(prefix) and "/" not in k[len(prefix) :]
            }
            return _Group(dict(target.get("attributes") or {}), direct)
        head, _, rest = rest.partition("/")
        node = children.get(head) or {}
        if not (node.get("consolidated_metadata") or {}).get("metadata"):
            return None
    children = (node.get("consolidated_metadata") or {}).get("metadata") or {}
    direct = {k: v for k, v in children.items() if "/" not in k}
    return _Group(dict(node.get("attributes") or {}), direct)


def _v2_group(zmeta: Dict[str, Any], group: str) -> Optional[_Group]:
    """Get the attributes and direct child arrays of a group (zarr v2)."""
    meta: Dict[str, Any] = zmeta["metadata"]
    prefix = f"{group}/" if group else ""
    if f"{prefix}.zgroup" not in meta:
        return None
    children: Dict[str, Dict[str, Any]] = {}
    for key, value in meta.items():
        if not key.startswith(prefix):
            continue
        name, _, kind = key[len(prefix) :].rpartition("/")
        if not name or "/" in name:
            continue
        if kind in (".zarray", ".zgroup"):
            children.setdefault(name, {}).update(value)
        elif kind == ".zattrs":
            children.setdefault(name, {})["attributes"] = value
    arrays = {k: v for k, v in children.items() if "shape" in v}
    return _Group(dict(meta.get(f"{prefix}.zattrs") or {}), arrays)


class _LazyZarrArray(BackendArray):
    """An array that opens the zarr array only when its values are read.

    A small array (e.g. a time coordinate) is read whole on first use, with
    all its chunks fetched at once, and indexed in memory afterwards.
    """

    def __init__(
        self,
        open_array: Callable[[], zarr.Array[Any]],
        shape: Tuple[int, ...],
        dtype: np.dtype[Any],
    ) -> None:
        self._open_array = open_array
        self._wrapper: Optional[ZarrArrayWrapper] = None
        self._values: Optional[NumpyIndexingAdapter] = None
        self.shape = shape
        self.dtype = dtype

    def __getitem__(self, key: Any) -> Any:
        nbytes = int(np.prod(self.shape)) * self.dtype.itemsize
        if nbytes > ZARR_SMALL_ARRAY_BYTES:
            if self._wrapper is None:
                self._wrapper = ZarrArrayWrapper(self._open_array())
            return self._wrapper[key]
        if self._values is None:
            values = np.asarray(self._open_array()[...], dtype=self.dtype)
            self._values = NumpyIndexingAdapter(values)
        if isinstance(key, OuterIndexer):
            return self._values.oindex[key]
        if isinstance(key, VectorizedIndexer):
            return self._values.vindex[key]
        return self._values[key]


def _variable(
    dims: Tuple[str, ...], data: BackendArray, attrs: Dict[str, Any]
) -> xr.Variable[Any, Any]:
    # as xarray's zarr backend: a native string dtype is kept in the encoding
    dtype: np.dtype[Any] = getattr(data, "dtype")
    encoding = {"dtype": dtype} if dtype.kind == "T" else {}
    return xr.Variable(dims, LazilyIndexedArray(data), attrs, encoding)


class ConsolidatedZarrStore(AbstractDataStore):
    """A read-only xarray data store for one group of a consolidated store.

    Variables get the dimensions and attributes xarray's zarr backend gives
    them; their data is lazy.

    Parameters
    ^^^^^^^^^^
    root:
        The store metadata, from :func:`zarr_root`.
    group:
        Path of the group inside the store, ``""`` for the root.
    """

    def __init__(self, root: ZarrRoot, group: str) -> None:
        self._root = root
        self._group = group
        if root.zarr_format == 3:
            node = _v3_group(root.metadata, group)
        else:
            node = _v2_group(root.metadata, group)
        if node is None:
            raise KeyError(f"group {group!r} not in the consolidated metadata")
        self._node = node

    def _open_array(self, name: str, meta: Dict[str, Any]) -> zarr.Array[Any]:
        path = f"{self._group}/{name}" if self._group else name
        store_path = StorePath(self._root.store, path=path)
        return zarr.Array(AsyncArray.from_dict(store_path, copy.deepcopy(meta)))

    def _v3_variable(self, name: str, meta: Dict[str, Any]) -> xr.Variable[Any, Any]:
        shape = tuple(meta["shape"])
        dims = tuple(meta.get("dimension_names") or ())
        if len(dims) != len(shape):
            raise KeyError(f"{name} has no dimension_names")
        attrs = dict(meta.get("attributes") or {})
        data_type = meta.get("data_type")
        data: BackendArray
        if isinstance(data_type, str) and data_type in _NUMERIC_V3:
            data = _LazyZarrArray(
                lambda: self._open_array(name, meta), shape, np.dtype(data_type)
            )
        else:  # strings, extension types: let zarr work out the dtype
            data = ZarrArrayWrapper(self._open_array(name, meta))
        if "_FillValue" in attrs:
            attrs["_FillValue"] = FillValueCoder.decode(attrs["_FillValue"], data.dtype)
        return _variable(dims, data, attrs)

    def _v2_variable(self, name: str, meta: Dict[str, Any]) -> xr.Variable[Any, Any]:
        array = self._open_array(name, meta)
        attrs = dict(meta.get("attributes") or {})
        dims = tuple(attrs.pop("_ARRAY_DIMENSIONS"))
        attrs = {k: v for k, v in attrs.items() if not k.lower().startswith("_nc")}
        if array.fill_value is not None:
            attrs["_FillValue"] = array.fill_value
        dtype = ZarrArrayWrapper(array).dtype
        data = _LazyZarrArray(lambda: array, tuple(array.shape), dtype)
        return _variable(dims, data, attrs)

    def get_variables(self) -> Dict[str, xr.Variable[Any, Any]]:
        """Get the (lazy) variables of the group."""
        variables: Dict[str, xr.Variable[Any, Any]] = {}
        for name, meta in self._node.children.items():
            if self._root.zarr_format == 3:
                if meta.get("node_type") == "array":
                    variables[name] = self._v3_variable(name, meta)
            else:
                variables[name] = self._v2_variable(name, meta)
        return variables

    def get_attrs(self) -> Dict[str, Any]:
        """Get the attributes of the group."""
        return {
            k: v for k, v in self._node.attrs.items() if not k.lower().startswith("_nc")
        }


def open_consolidated(
    store_uri: str, group: str, fs: Any, **read_kws: Any
) -> Optional[xr.Dataset]:
    """Open a group of a zarr store from the store's consolidated metadata.

    Parameters
    ^^^^^^^^^^
    store_uri:
        URI of the store root, e.g. ``s3://bucket/x.zarr``.
    group:
        Path of the group inside the store, ``""`` for the root.
    fs:
        The fsspec file system to read the store with.
    **read_kws:
        Keyword arguments passed to :func:`xarray.open_dataset`.

    Returns
    ^^^^^^^
    xarray.Dataset or None:
        A lazy dataset without indexes, or None if the store has no
        consolidated metadata.

    Raises
    ^^^^^^
    KeyError:
        If the group is not in the consolidated metadata, or an array has
        no dimension names.
    """
    root = zarr_root(store_uri, fs)
    if root is None:
        return None
    store = ConsolidatedZarrStore(root, group)
    kwargs: Dict[str, Any] = {
        "chunks": None,
        **read_kws,
        "create_default_indexes": False,
    }
    return xr.open_dataset(store, **kwargs)
