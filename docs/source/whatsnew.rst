What's new
==========

This document highlights major changes and additions across releases.

v2612.0.0
---------
* Zarr datatrees (e.g. HEALPix pyramids ``x.zarr/<freq>/level_XX``): every
  group that holds arrays becomes an entry of its own. Before, only the root
  of a store was looked at. Flat stores are indexed as before.
* New ``path_specs.version_pattern``: take the version from the name of an
  entry (``ceres-ed4b-wp1.zarr``) instead of a directory level. The highest
  version goes to ``latest``, all of them to ``files``.
* Versions are compared by number: ``v10`` is newer than ``v9``. This also
  holds for version directories.
* Zarr stores with consolidated metadata are opened from that metadata,
  read once per worker and store, instead of with ``xarray.open_zarr`` for
  every group. Only the arrays a rule needs (e.g. ``time``) are read. Turn it
  off with ``data_specs.zarr_fast_path = false``.
* Fix ``coord`` in ``data_specs.stats`` rules being ignored, which gave the
  default time range (years 1 to 9999). It is an alias of ``coords`` now.
* Fix ``__variables__`` in ``data_specs.globals`` returning nothing, and
  ``__variable__`` returning coordinates, too.
* Fix stats rules failing on local netCDF files.

v2610.0.0
---------
* Named connections: describe metadata stores once in
  ``~/.config/metadata-crawler/connections.toml`` and use their names instead
  of paths or URLs on the command line (``mdc glance prod``). In Python, pass
  the connection objects from
  :func:`metadata_crawler.connections.read_configfiles`.
* Credentials live in a separate ``secrets.toml``, which must be private
  (``chmod 600``) and can be encrypted with age (``secrets.toml.age``, needs
  ``metadata-crawler[vault]``).
* New ``mdc init-config`` command and :func:`metadata_crawler.init_config`
  to create commented templates of both files.
* New ``--mdc-config``/``--mdc-secrets`` options and ``MDC_CONFIG_PATH``/
  ``MDC_SECRETS_PATH`` environment variables.
* Index systems take named connections too: ``mdc solr index prod --server
  solr-prod`` and ``mdc mongo index prod --url mongo-search``. Solr
  connections authenticate with HTTP Basic auth or a Bearer token and support
  ``ca_file`` and ``verify_ssl``. Index plugins support named connections
  with a connection model, see :ref:`add_backends`.
* Credentials are masked in logs and error messages and are no longer
  written into catalogue metadata.
* Fix ``-v``, ``--log-suffix`` and the new options being ignored when given
  before the sub-command.
* Fix ``mongodb+srv://`` URLs being rewritten to ``mongodb://``.
* Fix the MongoDB index system never closing its client.
* Fix the documented entry point groups for plugins: ``metadata_crawler.storage``
  and ``metadata_crawler.ingester``.
* Enable deleting subsets of metadata from the source of truth.

v2608.2.0
---------
* Use keyword arguments for ``xarray.open_zarr`` when opening zarr stores.
* Make time range increase monotonically
* S3: stop at ``.zarr`` suffix when crawling.
* S3: strip trailing ``/`` when listing dirs.

v2608.1.0
---------
* Enable streaming for DB batches.


v2608.0.0
---------
* Bug fixes for solr core rotation in blue/green deployment.


v2607.2.0
---------
* S3 receives ``http`` urls for access based file  attributes.


v2607.1.0
---------
* Use ``s3://`` style URL for s3 based resources.

v2607.0.0
---------
* Always display trace back on exit status 1
* Blue/green (zero-downtime) index rotation for Solr and MongoDB via
  ``mdc <backend> index --rotate``. Indexes into a fresh core/collection,
  validates it (``--min-docs``), then swaps it into production atomically and
  drops the old data. Aborts without touching the live index if the new one is
  short.

v2605.0.0
---------
* Enable glob pattern for indexing metadata stores.
* Add support for storing meta data crawls into MongoDB and PostgreSQL.
* Enable/disable rich logging for headless modes.

v2602.0.0
---------
* Bug fixing.

v2511.2.2
---------
* Faster config loading.

v2511.2.1
---------
* Bug fixing.

v2511.2.0
---------
* Bug fixing.

v2511.1.2
---------
* Do not install uvloop on windows.


v2511.1.1
---------
* Windows bug fixing.

v2511.1.0
---------
* The CLI ``add`` command and the Python ``add`` and ``async_add`` functions
  support multiple configuration input files. Glob patterns are also supported.
* The catalogue argument has been rearranged and is now a keyword argument in
  the Python functions: ``add("data.yaml", "drs-config.toml")``
  and ``async_add("data.yaml", "drs-config.toml")`` become
  ``add("drs-config.toml", store="data.yaml")`` and
  ``async_add("drs-config.toml", store="data.yaml")``.
* Add a Rust-based POSIX backend for faster POSIX filesystem crawling.

.. warning::

    If the ``store`` keywords in :mod:`metadata_crawler.add` and
    :mod:`metadata_crawler.async_add` are omitted the
    output catalogue will be interpreted as config file.



v2510.1.1
---------
* Fix bug for determining latest versions.

v2510.1.0
---------
* Do not set default port for solr indexing.
* Add inferring CMOR style time-frequency from dataspecs.

v2510.0.2
---------
* Allow any type of additional keys.


v2510.0.1
---------
* Bug fixing

v2510.0.0
---------
* Restructure solr ingest.
* Make directory and filename parts in path specs optional.

v2509.0.2
----------
* Display progressbar for ingestion.
* Improved logging.
* Fix S3 "flat directory bug".
* Drop dataset versioning if crawl path if past version position.
* Fix "time" bug.
* Add an optional index suffix for solr cores and mongo collections.
* Add Multi threaded solr indexing.

v2509.0.1
----------

* Initial release of the documentation.
* Added support for multiple storage backends (POSIX, S3, Swift,
  Intake, FDB5) and index backends (Apache Solr, MongoDB).
* Introduced a Jinja2 templating engine for configuration defaults.
* Implemented dialect inheritance and dataset overrides.
* Provided a CLI based on Typer with ``crawl``, ``index`` and
  ``delete`` commands.
* Added asynchronous API alongside synchronous wrappers.

Future changes will be documented in this file.
