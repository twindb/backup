.. highlight:: shell

.. _installation:

============
Installation
============

**TwinDB Backup** requires Python 3.11.5 or newer on Linux.
The installation below uses Python 3.15, the version used for development
and CI. `uv <https://docs.astral.sh/uv/>`_ installs it in a virtual
environment independently of the system Python.

Releases up to 3.3.0 shipped as DEB/RPM packages for Ubuntu and CentOS instead,
from the `Releases <https://github.com/twindb/backup/releases>`_.

Install `uv <https://docs.astral.sh/uv/getting-started/installation/>`_,
then install TwinDB Backup in a virtual environment in ``/opt/twindb-backup``, as root.
Replace ``<tag>`` with the release to install.

.. code-block:: console

    # Create the virtual environment with Python 3.15
    uv venv --python 3.15 /opt/twindb-backup
    # Install TwinDB Backup in it
    uv pip install --python /opt/twindb-backup/bin/python "git+https://github.com/twindb/backup@<tag>"

uv installs the newest dependency versions that the ranges in the release's ``pyproject.toml`` allow.
It doesn't read ``uv.lock``. That file pins the versions that development and CI use,
as :doc:`contributing` describes.

The tool is ``/opt/twindb-backup/bin/twindb-backup``.

Install the configuration file in ``/etc/twindb/twindb-backup.cfg``
and the cron configuration in ``/etc/cron.d/twindb-backup``:

.. code-block:: console

    install -d -m 700 /etc/twindb
    curl -fsSL -o /etc/twindb/twindb-backup.cfg \
        https://raw.githubusercontent.com/twindb/backup/<tag>/support/twindb-backup.cfg
    chmod 600 /etc/twindb/twindb-backup.cfg
    curl -fsSL -o /etc/cron.d/twindb-backup \
        https://raw.githubusercontent.com/twindb/backup/<tag>/support/twindb-backup.cron

Percona XtraBackup isn't bundled; install it separately for MySQL backups.

For configuration see :ref:`usage`.
