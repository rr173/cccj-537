.. currentmodule:: limits

.. _storage:

================
Storage Backends
================

Supported versions
==================

.. image:: https://img.shields.io/github/actions/workflow/status/alisaifee/limits/compatibility.yml?logo=github&style=for-the-badge&labelColor=#282828
   :alt: GitHub Workflow Status
   :target: https://github.com/alisaifee/limits/actions/workflows/compatibility.yml

-----

**limits** is tested and known to work with the following versions of the
dependency libraries and the associated storage versions.

The CI tests against these versions on a nightly basis and you can see
the results in `github <https://github.com/alisaifee/limits/actions/workflows/compatibility.yml>`_.

.. tab:: Redis

   Dependency versions:

   .. literalinclude:: ../../requirements/storage/redis.txt

   Dependency versions (async):

   .. literalinclude:: ../../requirements/storage/async-redis.txt

   .. note::
     .. versionadded:: 4.2
        :pypi:`redis` can be used instead of :pypi:`coredis` by setting
        :paramref:`limits.aio.storage.RedisStorage.implementation` to ``redispy``

   `Redis Server <https://redis.io>`_

   .. program-output:: bash -c "cat ../../.github/workflows/compatibility.yml | grep -o -P 'LIMITS_REDIS_SERVER_VERSION=[\d\.]+' | cut -d = -f 2 | sort --version-sort | uniq"

.. tab:: Redis Cluster

   Dependency versions:

   .. literalinclude:: ../../requirements/storage/rediscluster.txt

   Dependency versions (async):

   .. literalinclude:: ../../requirements/storage/async-redis.txt

   .. note::
      .. versionadded:: 4.2
         :pypi:`redis` can be used instead of :pypi:`coredis` by setting
         :paramref:`limits.aio.storage.RedisClusterStorage.implementation` to ``redispy``

   `Redis Cluster <https://redis.io/topics/cluster-tutorial>`_

   .. program-output:: bash -c "cat ../../.github/workflows/compatibility.yml | grep -o -P 'LIMITS_REDIS_SERVER_VERSION=[\d\.]+' | cut -d = -f 2 | sort --version-sort | uniq"

.. tab:: Memcached

   Dependency versions:

   .. literalinclude:: ../../requirements/storage/memcached.txt

   Dependency versions (async):

   .. literalinclude:: ../../requirements/storage/async-memcached.txt

   `Memcached <https://memcached.org/>`_

   .. program-output:: bash -c "cat ../../.github/workflows/compatibility.yml | grep -o -P 'LIMITS_MEMCACHED_SERVER_VERSION=[\d\.]+' | cut -d = -f 2 | sort --version-sort | uniq"

.. tab:: MongoDB

   Dependency versions:

   .. literalinclude:: ../../requirements/storage/mongodb.txt

   Dependency versions (async):

   .. literalinclude:: ../../requirements/storage/async-mongodb.txt

   `MongoDB <https://www.mongodb.com/>`_

   .. program-output:: bash -c "cat ../../.github/workflows/compatibility.yml | grep -o -P 'LIMITS_MONGODB_SERVER_VERSION=[\d\.]+' | cut -d = -f 2 | sort --version-sort | uniq"

.. tab:: Valkey

   Dependency versions:

   .. literalinclude:: ../../requirements/storage/valkey.txt

   Dependency versions (async):

   .. literalinclude:: ../../requirements/storage/async-valkey.txt

   `Valkey <https://www.valkey.io/>`_

   .. program-output:: bash -c "cat ../../.github/workflows/compatibility.yml | grep -o -P 'LIMITS_VALKEY_SERVER_VERSION=[\d\.]+' | cut -d = -f 2 | sort --version-sort | uniq"

Storage scheme
==============

**limits** uses a url style storage scheme notation (similar to the JDBC driver
connection string notation) for configuring and initializing
storage backends. This notation additionally provides a simple
mechanism to both identify and configure the backend implementation based on
a single string argument.

The storage scheme follows the format :code:`{scheme}://{parameters}`

:func:`limits.storage.storage_from_string` is provided to
lookup and construct an instance of a storage based on the storage scheme. For example::

 import limits.storage
 uri = "redis://localhost:9999"
 options = {}
 redis_storage = limits.storage.storage_from_string(uri, **options)

The additional `options` key-word arguments are passed as is to the constructor of the storage
and handled differently by each implementation. Please refer to the API documentation in
the :ref:`api:storage` section for details.


Examples
========

In-Memory Storage
-----------------
The in-memory storage (:class:`~limits.storage.MemoryStorage`) takes no parameters so the only relevant value is :code:`memory://`

Local Persistent File Storage
-----------------------------
The :class:`~limits.storage.FileStorage` backend keeps the moving-window
history in a local directory with no external service. It implements the same
:class:`~limits.storage.base.MovingWindowSupport` decision semantics as
:class:`~limits.storage.MemoryStorage`, but every confirmed deduction is
appended to a checksummed write-ahead log and fsynced before the call returns.
Reopening the same directory restores the confirmed timestamps, so entries
keep their original expiry instants (a restart does not reset the quota).

The directory can be supplied as a plain path or through a URI using any of the
``file``, ``dir``, ``directory``, ``local`` or ``persistent`` schemes::

    from limits.storage import storage_from_string
    from limits.strategies import MovingWindowRateLimiter
    from limits import RateLimitItemPerSecond

    storage = storage_from_string("file:///var/lib/collector/quota")
    limiter = MovingWindowRateLimiter(storage)
    rule = RateLimitItemPerSecond(100, namespace="COLLECT")  # 100 / 1 second

    if limiter.hit(rule, "station-7"):
        ...

Equivalent explicit construction::

    from limits.storage.file import FileStorage

    storage = FileStorage("/var/lib/collector/quota")
    # or FileStorage(directory="/var/lib/collector/quota", fsync=True)

Concurrency is safe across threads and processes: an in-process re-entrant
lock plus an ``flock(2)`` on the directory's ``lock`` file serialize the
check-and-commit critical section, so two writers racing for the last unit of
one account can never over-deduct. Rejected deductions write no records.

Crash safety: each log frame has a length prefix and CRC32. A torn final
update (partial bytes after a power loss or kill) fails validation and is
discarded on recovery, while every fully committed frame is retained; the torn
tail is truncated before new appends. Compaction rewrites the log atomically
(``window.log.tmp`` + ``fsync`` + ``os.replace`` + directory fsync).

Read-only snapshots pin both the committed state and the wall-clock instant
at opening; later deductions, expirations and compaction never change them.
Multiple snapshots may be open at once and closed independently::

    snapshot = storage.snapshot()          # pinned state + time
    snapshot.remaining("COLLECT/station-7/100/1/second", 100, 1)
    snapshot.get_window_stats(rule, "station-7")
    snapshot.close()

Expired space is reclaimed with :meth:`~limits.storage.FileStorage.compact`
(aliases ``reclaim`` / ``vacuum`` / ``reclaim_expired``); already-open
snapshots keep reading from their immutable in-memory copies::

    result = storage.compact()             # drop records older than the
                                           # largest window used so far
    storage.compact(retention_seconds=1)   # or an explicit retention

A rule-bound convenience facade is available as
:class:`~limits.storage.persistent.PersistentMovingWindow`
(``PersistentMovingWindow(directory, limit=100, window_seconds=1)`` with
``allow`` / ``remaining`` / ``snapshot`` / ``compact``). The end-to-end
acceptance driver (16 accounts, 16000 allowed deductions, a kept-open
snapshot, compaction and the 16 MiB directory bound) is
``scripts/acceptance_persistent_window.py`` in the source checkout.

Two-level reservation and settlement
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
When one sampling batch must reserve quota on **two** moving windows at once
(a station-wide line and a per-device line) while the real usage is only known
after the batch finishes, use
:class:`~limits.storage.reservation.ReservationQuota`. A reserve atomically
holds the requested amount on both lines only when both have enough room;
otherwise neither line changes and the rejection is itself persisted. A settle
then reports the measured actual usage (zero up to the reserved amount),
releases the unused part of both lines immediately and keeps the actual usage
at the original reservation timestamp until each window's own expiry. An
unsettled reservation releases both lines at its deadline and a later settle
returns ``"expired"``. Every verdict is keyed by the caller's request id, so
losing the response and retrying with the same id and parameters returns the
original result, even after a crash, reopen, expiration and compaction;
mismatched retries raise
:class:`~limits.storage.file.ReservationConflict`::

    from limits.storage import ReservationQuota, QuotaRule

    quota = ReservationQuota("/var/lib/collector/quota")
    station = QuotaRule("STATION", "site-1", limit=1000, window_seconds=60)
    device = QuotaRule("DEVICE", "probe-7", limit=100, window_seconds=10)

    verdict = quota.reserve("batch-001", station, device,
                            amount=8, ttl_seconds=5)
    if verdict.accepted:
        outcome = quota.settle("batch-001", actual=3)  # releases 5 on both

The two lines may carry different limits and window lengths and always use
different billing keys. Reservations are committed to a separate,
CRC-framed ``requests.log`` ledger in the same directory; a torn append is
discarded on recovery so an update can never take effect on only one line, and
compaction never removes the ledger, which keeps request-id retries
idempotent. Ordinary deductions share the same quota as the reservations.

Memcached Storage
-----------------

Requires the location of the memcached server(s). As such
the parameters is a comma separated list of :code:`{host}:{port}` locations such as
:code:`memcached://localhost:11211` or
:code:`memcached://localhost:11211,localhost:11212,192.168.1.1:11211` etc...
or a path to a unix domain socket such as :code:`memcached:///var/tmp/path/to/sock`

Depends on: :pypi:`pymemcache`

Redis Storage
-------------

Requires the location of the redis server and optionally the database number.
:code:`redis://localhost:6379` or :code:`redis://localhost:6379/n` (for database `n`).

If the redis server is listening over a unix domain socket you can use :code:`redis+unix:///path/to/sock`
or :code:`redis+unix:///path/to/socket?db=n` (for database `n`).

If the database is password protected the password can be provided in the url, for example
:code:`redis://:foobared@localhost:6379` or :code:`redis+unix://:foobered/path/to/socket` if using a UDS.

For scenarios where a redis connection pool is already available and can be reused, it can be provided
in :paramref:`~limits.storage.storage_from_string.options`, for example::

    pool = redis.connections.BlockingConnectionPool.from_url("redis://.....")
    storage_from_string("redis://", connection_pool=pool)

Depends on: :pypi:`redis`


.. versionadded:: 4.3

   If the database ``uri`` scheme uses ``valkey`` instead of ``redis`` the implementation
   used will be from :pypi:`valkey` instead of :pypi:`redis`.

Redis+SSL Storage
-----------------

The official Redis client :pypi:`redis` supports redis connections over SSL with the scheme
You can add ssl related parameters in the url itself, for example:
:code:`rediss://localhost:6379/0?ssl_ca_certs=./tls/ca.crt&ssl_keyfile=./tls/client.key`.


Depends on: :pypi:`redis`

Redis+Sentinel Storage
----------------------

Requires the location(s) of the redis sentinel instances and the `service-name`
that is monitored by the sentinels.
:code:`redis+sentinel://localhost:26379/my-redis-service`
or :code:`redis+sentinel://localhost:26379,localhost:26380/my-redis-service`.

If the sentinel is password protected the username and/or password can be provided in the url,
for example  :code:`redis+sentinel://:sekret@localhost:26379/my-redis-service`

When authentication details are provided in the url they will be used for both the sentinel
and as connection arguments for the underlying redis nodes managed by the sentinel.

If you need fine grained control it is recommended to use the additional :paramref:`~limits.storage.storage_from_string.options`
arguments. More details can be found in the API documentation for :class:`~limits.storage.RedisSentinelStorage` (or the async version: :class:`~limits.aio.storage.RedisSentinelStorage`).

Depends on: :pypi:`redis`

Redis Cluster Storage
---------------------

Requires the location(s) of the redis cluster startup nodes (One is enough).
:code:`redis+cluster://localhost:7000`
or :code:`redis+cluster://localhost:7000,localhost:7001`

If the cluster is password protected the username and/or password can be provided in the url,
for example  :code:`redis+cluster://:sekret@localhost:7000,localhost:7001`

Depends on: :pypi:`redis`

MongoDB Storage
---------------

Requires the location(s) of a mongodb installation using the uri schema
described by the `Mongodb URI Specification <https://github.com/mongodb/specifications/blob/master/source/uri-options/uri-options.md>`_

Examples:

  - Local instance: ``mongodb://localhost:27017/``
  - Instance with SSL: ``mongodb://mymongo.com/?tls=true``
  - Local instance with SSL & self signed/invalid certificate: ``mongodb://localhost:27017/?tls=true&tlsAllowInvalidCertificates=true``

Depends on: :pypi:`pymongo`

Async Storage
=============

When using limits in an async code base the same uri schema can be used
to query for an async implementation of the storage by prefixing the
scheme with ``async+``.

For example:

- ``async+redis://localhost:6379/0``
- ``async+rediss://localhost:6379/0``
- ``async+redis+cluster://localhost:7000,localhost:7001``
- ``async+redis+sentinel://:sekret@localhost:26379/my-redis-service``
- ``async+memcached://localhost:11211``
- ``async+mongodb://localhost:27017``
- ``async+memory://``

For implementation details of currently supported async backends refer to :ref:`api:async storage`
