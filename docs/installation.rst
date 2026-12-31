.. highlight:: shell

.. _installation:

============
Installation
============

Each release has one package: a .deb for Ubuntu 24.04 (noble) on amd64. It brings its own Python and
Python packages, in ``/opt/twindb-backup``, and doesn't use the system's.
On other systems, install `from a git tag`_.

Install the package
-------------------

Download the .deb from the release's assets on the `Releases <https://github.com/twindb/backup/releases>`_ page,
and install it with ``apt``, as root. Releases up to 3.3.0 don't have it.

.. code-block:: console

    # Download the package
    curl -fLO "https://github.com/twindb/backup/releases/download/3.3.0/twindb-backup_3.3.0-1_amd64.deb"
    # Install it and what it depends on
    apt install ./twindb-backup_3.3.0-1_amd64.deb

The tool is ``/usr/bin/twindb-backup``. The package also creates two files, each only if it is absent:

* ``/etc/twindb/twindb-backup.cfg``, the configuration. Edit it before cron starts the first backup, at the next full
  hour: see :ref:`usage`.
* ``/etc/cron.d/twindb-backup``, the cron configuration that runs the backups.

They are yours from then on. The package never changes or deletes them, on upgrade, removal or purge.
The examples of the installed version are in ``/opt/twindb-backup/support``.

The package depends on what a file backup with the default settings runs. Install what your configuration needs besides
that: ``gpg`` for encryption, or ``pigz``, ``bzip2`` or ``lbzip2`` for another compression program. Database backups
need Percona XtraBackup or, for MariaDB, ``mariadb-backup``. They aren't bundled: install the version that belongs to
your server, as :ref:`usage` describes.

Upgrade from 3.3.0
------------------

.. warning::

    Never purge the 3.3.0 package, neither before the upgrade nor instead of it. Its purge script deletes
    ``/etc/twindb/twindb-backup.cfg`` and ``/etc/cron.d/twindb-backup``.

Install the new package over 3.3.0, as above. ``apt`` replaces 3.3.0 in place: the configuration and the cron
configuration stay as they are, and the rest of 3.3.0 goes away. If you removed 3.3.0 without purging it, install the
new package in the same way.

3.3.0 let every user read the local copies in ``keep_local_path``. New copies are private, but the ones that are there
and their directories keep their modes. If you have such copies, close their directory to other users:

.. code-block:: console

    chmod 700 /var/backup/local

Upgrade while no backup runs. The upgrade replaces files that a running backup still needs.

3.3.0 depended on ``libtool``, ``logrotate``, ``net-tools`` and ``sudo``. The new package doesn't, so ``apt`` may list
them as no longer required. Check that list before you run ``apt autoremove``.

Remove the package
------------------

.. code-block:: console

    apt remove twindb-backup

The configuration and the cron configuration stay, so cron keeps trying to run the tool.
Delete ``/etc/cron.d/twindb-backup`` if you don't install the package again.

.. _from a git tag:

Install from a git tag
----------------------

Where the package doesn't install, **TwinDB Backup** runs on Linux with Python 3.11.5 or newer. The installation
below uses Python 3.15, like the package. `uv <https://docs.astral.sh/uv/>`_ installs it in a virtual environment
independently of the system Python. This works for releases after 3.3.0.

Don't combine it with the package: both use ``/opt/twindb-backup``. To move to the package later,
first delete ``/opt/twindb-backup`` and ``/usr/local/bin/twindb-backup``.

Install `uv <https://docs.astral.sh/uv/getting-started/installation/>`_,
then install TwinDB Backup in a virtual environment in ``/opt/twindb-backup``, as root:

.. code-block:: console

    # Create the virtual environment with Python 3.15
    uv venv --python 3.15 /opt/twindb-backup
    # Install TwinDB Backup in it
    uv pip install --python /opt/twindb-backup/bin/python "git+https://github.com/twindb/backup@3.3.0"
    # Put the tool on the PATH, also for cron
    ln -s /opt/twindb-backup/bin/twindb-backup /usr/local/bin/twindb-backup

uv installs the newest dependency versions that the ranges in the release's ``pyproject.toml`` allow.
It doesn't read ``uv.lock``. That file pins the versions that the package, development and CI use,
as :doc:`contributing` describes.

Install the configuration file in ``/etc/twindb/twindb-backup.cfg``
and the cron configuration in ``/etc/cron.d/twindb-backup``:

.. code-block:: console

    install -d -m 700 /etc/twindb
    curl -fsSL -o /etc/twindb/twindb-backup.cfg \
        https://raw.githubusercontent.com/twindb/backup/3.3.0/support/twindb-backup.cfg
    chmod 600 /etc/twindb/twindb-backup.cfg
    curl -fsSL -o /etc/cron.d/twindb-backup \
        https://raw.githubusercontent.com/twindb/backup/3.3.0/support/twindb-backup.cron
