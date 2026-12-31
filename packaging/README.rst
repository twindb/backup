=========================
The twindb-backup package
=========================

``make package`` builds a self-contained .deb for Ubuntu noble on amd64 into ``dist/``. It has a
python-build-standalone CPython, the runtime dependencies from ``uv.lock`` and TwinDB Backup from the checkout, and is
packaged with nfpm.

Build and test it only with the make targets. They run in disposable containers, and the scripts refuse to run outside
one, because they write ``/opt``, ``/etc`` and ``/usr/bin``.

``Dockerfile``
    The build environment, Ubuntu noble with pinned uv and nfpm, and the environment of the S3 test, a clean Ubuntu
    noble with only uv added.

``build.sh``
    Builds the package (``make package``).

``nfpm.yaml``
    The package's metadata, dependencies and contents.

``postinst``
    Creates the config and the cron file, each only if it is absent.

``smoke-test.sh``, ``smoke_test.py``
    Test a new install (``make package-smoke-test``).

``upgrade-test.sh``
    Tests the upgrade from 3.3.0, removal and purge (``make package-upgrade-test``).

``s3-test.sh``, ``s3_test.py``
    Test backups to S3 and restores (``make package-s3-test``).

``release.sh``
    Checks that a tag can be released, makes or updates the draft of its GitHub release, and publishes it when a person
    asks for that. The Release workflow runs it, and it installs nothing. ``tests/unit/test_release.py`` tests both.

``release-notes/``
    The text of each release, from 4.0.0 on. ``CONTRIBUTING.rst`` describes a release.

The S3 test
-----------

``make package-s3-test`` installs the package from ``dist/`` and runs it as cron does, with the configuration and the
cron job of "Keep every monthly backup in Glacier Deep Archive" in ``docs/usage.rst``. A backup that succeeds has to print
no warning. The test makes a GPG key and two
sources: one over 256 MiB, which the tool uploads and copies in parts, and one with a git repository, links and
different modes. Then it checks:

* the copies that daily backups make: their intervals, storage classes and encryption;
* which copies the retention deletes;
* restores: the restored tree, an archived copy, a missing secret key and damaged backups;
* the S3 permissions that the tool's requests need: exactly the ones in the policy in ``docs/usage.rst``. A request that
  the test doesn't know fails it.

S3 is `moto <https://docs.getmoto.org/>`_'s server in the same container, with the version from ``uv.lock``. The tool
finds it through ``AWS_ENDPOINT_URL``. There is no AWS account and no key, and before the test starts, the container
loses its DNS server, so no request reaches AWS.

Layout
------

``/opt/twindb-backup/python``
    The interpreter, with the dependencies and TwinDB Backup in its site-packages.

``/opt/twindb-backup/support``
    The example config and cron file, which ``postinst`` copies.

``/usr/bin/twindb-backup``
    A symlink to ``/opt/twindb-backup/python/bin/twindb-backup``.

``/etc/twindb/twindb-backup.cfg``, ``/etc/cron.d/twindb-backup``
    Not files of the package. No upgrade, removal or purge changes them.

3.3.0's interpreter was in ``/opt/twindb-backup/embedded``. The new one has another directory, so ``postinst`` can
delete the old one as a whole, with the bytecode that 3.3.0 wrote there and dpkg doesn't know.

Version
-------

The version is ``twindb_backup.__version__`` and the package revision, ``3.3.0-1``. ``PACKAGE_VERSION_SUFFIX`` marks a
build that isn't a release: ``+local`` builds ``3.3.0+local-1``, and CI's builds are
``3.3.0+ci.<run number>.<run attempt>-1``. They sort above ``3.3.0-1`` and below ``3.3.1-1``. The suffix doesn't change
what ``twindb-backup --version`` prints.

The Release workflow builds without a suffix, so a release's package is ``4.0.0-1``.

While ``__version__`` is 3.3.0, a build without a suffix has the version of 3.3.0's own package. ``apt`` doesn't
upgrade 3.3.0 to it, and ``make package-upgrade-test`` refuses it.

Dependencies
------------

The Python packages are exactly the runtime ones in ``uv.lock``, installed from wheels whose hashes it has. To change
one, change the lock (see ``CONTRIBUTING.rst``). ``.python-version`` has the version of Python, and the uv version in
``Dockerfile`` decides its patch release.
