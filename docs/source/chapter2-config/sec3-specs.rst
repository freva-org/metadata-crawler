.. _specs:

Path and data specs
-------------------

Metadata can be extracted from three primary sources: the file system
path and the dataset contents and the filesystem itself.  Dialects declare
how to interpret each via ``path_specs`` and ``data_specs``.

.. _path_specs:

Path specs (dir_parts and file_parts)
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* ``dir_parts`` lists facet names corresponding to directory
  components.  The crawler takes the relative path (between
  ``file_parts`` and the file name), splits it on ``/``, and assigns
  each segment in order.  If the number of segments differs from the
  length of ``dir_parts``, the extra segments are ignored.

* ``file_parts`` lists facet names corresponding to parts of the
  file name.  The file name (without extension) is split on the
  ``file_sep`` character (``_`` by default).  Each part is mapped
  to a facet.  When fewer parts are present than entries in
  ``file_parts`` the remainder is ignored; conversely extra parts are
  discarded.

This mechanism makes it easy to support DRS naming conventions like:


.. code-block:: console

    mip_era/activity_id/institution_id/source_id/experiment_id/member_id\
        /table_id/variable_id/grid_label/version/\
        variable_id_table_id_source_id_experiment_id_member_id_grid_label_time.nc

Versions
^^^^^^^^

Only the latest version of a dataset goes to the ``latest`` index; every
version goes to ``all``. Versions are found in one of two ways:

* **Version directory.** ``version`` is one of the ``dir_parts``. The crawler
  descends to that level and treats the highest directory name as the
  latest. Names are compared with numbers by value (``v10`` after ``v9``).

* **Version in the entry name** (``version_pattern``). A regular expression
  with a ``version`` group, matched against the names of the entries
  directly below the crawled directory. Entries whose names differ only in
  the version are versions of one dataset; the one with the highest version
  is the latest. Entries without a match are always latest. Point
  ``root_path`` at the directory that holds the versions.

.. admonition:: TOML CONFIG

  .. code-block:: toml

     # ceres/ceres-ed4b-wp1.zarr, ceres/ceres-ed4b-wp2.zarr: only wp2 is latest
     [drs_settings.dialect.waterpark.path_specs]
     version_pattern = '-(?P<version>wp\d+)\.zarr$'

.. _data_specs:

Data specs (data_specs)
^^^^^^^^^^^^^^^^^^^^^^^

``data_specs`` defines how to read attributes and variables from the
dataset file itself (e.g. netCDF, Zarr).  A ``data_specs`` table
contains three subsections:

* ``globals`` - A mapping from facet names to dataset global
  attribute names.  For example ``project = "mip_era"`` means the
  global attribute ``mip_era`` populates the ``project`` facet.

* ``var_attrs`` - Rules to extract attributes from specific
  variables.  Each entry describes the target facet, the variable
  name (can be a placeholder like ``__variable__`` meaning all
  variables, or a format string like ``{{variable}}`` that refers to
  the parsed ``variable`` facet), the attribute name

.. admonition:: TOML CONFIG

  .. code-block:: toml

     [drs_settings.dialect.cmip6.data_specs.var_attrs]
     # attach standard_name attribute of each variable to the facet 'variable'
     variable = { var="__variables__", attr="standard_name"}

* ``stats`` - Extract numeric statistics from variables or coordinate
  arrays.  Each entry specifies a ``stat`` type (``min``, ``max``,
  ``minmax``, ``range``, ``bbox`` or ``timedelta``), the target facet, and
  variables or coordinate names.  ``range`` returns start and end
  values (useful for time coordinates); ``bbox`` computes the
  bounding box from latitude and longitude variables.

.. admonition:: TOML CONFIG

  .. code-block:: toml

     [drs_settings.dialect.cmip6.data_specs.stats.time]
     stat   = "range"
     coord  = "time"
     default = ["1970-01-01", "1970-01-01"]

Infer the time frequency according to CMOR specifications:

.. admonition:: TOML CONFIG

  .. code-block:: toml

     [drs_settings.dialect.cmip6.data_specs.stats.time_frequency]
     stat   = "timedelta"
     var  = "time"
     default = "fx"



When ``sources`` includes ``data`` the crawler opens the dataset with
``xarray`` and applies these rules after path parsing.  A cache
mechanism ensures that repeated attribute lookups across many files
are efficient.

* ``read_kws`` - Keyword arguments that are passed to ``xarray`` to open datasets.
  Such as ``engine=netcdf``.
* ``zarr_fast_path`` - Open zarr datasets from the consolidated metadata of
  their store (default: ``true``). See below.

Zarr stores with consolidated metadata
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

A zarr datatree has one catalogue entry per group that holds arrays (for
example ``store.zarr/1hr/mean/level_08``). If the store has consolidated
metadata (zarr v3: ``consolidated_metadata`` in the root ``zarr.json``, zarr
v2: ``.zmetadata``), the crawler reads it once per worker process and store
and builds each group's dataset from it. Attributes, variables and
dimensions come from the metadata. Only the arrays whose values a rule uses
are read, for example ``time`` for a ``range`` or ``timedelta`` stat. Times
are decoded as ``xarray`` does (units, calendar). This works with every
storage backend and needs no change to the config.

Without consolidated metadata, or if anything goes wrong, the store is opened
with ``xarray.open_zarr`` as before (logged at debug level). To always use
``xarray.open_zarr``, turn the fast path off:

.. admonition:: TOML CONFIG

  .. code-block:: toml

     [drs_settings.dialect.cmip6.data_specs]
     zarr_fast_path = false

Limits:

* The datasets have no indexes (no ``pandas`` index for dimension
  coordinates). Rules that only read attributes and values, such as all
  built-in rules, are not affected.
* Metadata written to a store after a worker read it is not seen by that
  worker.
* ``read_kws`` that only ``xarray.open_zarr`` knows (e.g. ``consolidated``)
  make the crawler use ``xarray.open_zarr``.
* The order of the data variables is the order in the metadata.
