=============
TwinDB Backup
=============


.. image:: https://github.com/twindb/backup/actions/workflows/makefile.yml/badge.svg
    :target: https://github.com/twindb/backup/actions/workflows/makefile.yml

.. image:: https://github.com/twindb/backup/actions/workflows/intergration-tests.yml/badge.svg
    :target: https://github.com/twindb/backup/actions/workflows/intergration-tests.yml

.. image:: https://img.shields.io/codecov/c/github/twindb/backup.svg
    :target: https://codecov.io/gh/twindb/backup

.. image:: https://readthedocs.org/projects/twindb-backup/badge/
    :target: https://twindb-backup.readthedocs.io/
    :alt: Documentation Status

.. image:: https://img.shields.io/gitter/room/twindb/twindb-backup.svg
    :target: https://matrix.to/#/#twindb_backup:gitter.im
    :alt: Join the chat at https://gitter.im/twindb/backup

TwinDB Backup is a multipurpose tool for backing up MySQL database and regular files/directories on the file system.
It can store backup copies on a remote SSH server, Amazon S3, Azure Blob Storage,
or Google Cloud Storage.

TwinDB Backup accepts a backup copy stream from any of supported sources
(MySQL Server, Percona Server, Percona XtraDB Cluster, or file system)
and redirects the stream to a series of configurable modifiers.

The modifiers can compress the stream, encrypt it, and save a copy of
the stream on the local disk.

Compression options:

- gzip
- bzip2
- lbzip2
- pigz

Encryption options:

- Public/private key encryption

Because TwinDB Backup encrypts the stream itself it ensures transfer encryption
as well as encryption at rest.

After the stream passed all modifiers it is sent to one of the configured
backup destination. It can be:

- Amazon S3 bucket
- Azure Blob Storage account
- Google Cloud Storage bucket
- Any server with SSH demon

.. figure:: https://user-images.githubusercontent.com/1763754/56677794-20901b80-6676-11e9-8f71-8de0b0b6f066.png
    :width: 800px
    :align: center
    :height: 600px
    :alt: TwinDB Backup Architecture
    :figclass: align-center

    TwinDB Backup Architecture

The tool can easily restore the backup copies.
Read full documentation on https://twindb-backup.readthedocs.io.


Features
--------

**TwinDB Backup** key features:

- MySQL full and incremental backups
- Zero seconds Recovery Point Objective (RPO) with MySQL binary log backups
- Percona Xtradb Cluster backups
- File and directory backups that continue with a warning when GNU tar exits
  with status 1 during archive creation
- Automatic weekly and monthly S3 copies from daily file backups,
  including catch-up after a missed Sunday or first of the month
- Backups verification
- Backups monitoring and alerting:
    - Recovery Time Objective (RTO)
    - Backups heartbeat
    - Backups verification heartbeat
- PCI-DSS compliant:
    - Transfers encryption
    - Encryption at rest
- GDPR compliant:
    - Strictly enforced retention policy

**TwinDB Backup** storage options:

- Amazon S3 with per-interval storage classes, including Glacier Deep Archive
- Azure Blob Storage
- Google Cloud Storage
- Remote SSH server
- Optional local copy with the same encryption as the uploaded backup


Other features:

- Keep all copies or a fixed count for each hourly, daily, weekly, monthly or yearly interval
- Separate retention policy for remote and local backup copies
- Email notifications
- Datadog/StatsD integration
- A cron configuration to run the backups, in ``support/twindb-backup.cron``


How do I get set up?
--------------------

**TwinDB Backup** requires Python 3.11.5 or newer. The installation below
uses Python 3.15, the version used for development and CI.
`uv <https://docs.astral.sh/uv/>`_ installs it in a virtual environment
independently of the system Python.

Installing TwinDB Backup
~~~~~~~~~~~~~~~~~~~~~~~~

Install appropriate Percona XtraBackup version (2.4 for MySQL 5.6, 5.7 or 8.0 for MySQL 8.0).

.. code-block:: console

    # Download the package
    wget https://downloads.percona.com/downloads/Percona-XtraBackup-2.4/Percona-XtraBackup-2.4.26/binary/debian/focal/x86_64/percona-xtrabackup-24_2.4.26-1.focal_amd64.deb
    # Install XtraBackup
    apt install ./percona-xtrabackup-24_2.4.26-1.focal_amd64.deb

Install `uv <https://docs.astral.sh/uv/getting-started/installation/>`_,
then install TwinDB Backup in a virtual environment in ``/opt/twindb-backup``, as root.
Replace ``<tag>`` with the release to install, from `Releases <https://github.com/twindb/backup/releases>`_.
Releases up to 3.3.0 shipped as DEB/RPM packages instead and don't install this way.

.. code-block:: console

    # Create the virtual environment with Python 3.15
    uv venv --python 3.15 /opt/twindb-backup
    # Install TwinDB Backup in it
    uv pip install --python /opt/twindb-backup/bin/python "git+https://github.com/twindb/backup@<tag>"

uv installs the newest dependency versions that the ranges in the release's ``pyproject.toml`` allow.
It doesn't read ``uv.lock``. That file pins the versions that development and CI use,
as ``CONTRIBUTING.rst`` describes.

The tool is ``/opt/twindb-backup/bin/twindb-backup``.
Install the configuration file and the cron configuration:

.. code-block:: console

    install -d -m 700 /etc/twindb
    curl -fsSL -o /etc/twindb/twindb-backup.cfg \
        https://raw.githubusercontent.com/twindb/backup/<tag>/support/twindb-backup.cfg
    chmod 600 /etc/twindb/twindb-backup.cfg
    curl -fsSL -o /etc/cron.d/twindb-backup \
        https://raw.githubusercontent.com/twindb/backup/<tag>/support/twindb-backup.cron

Configuring TwinDB Backup
~~~~~~~~~~~~~~~~~~~~~~~~~

TwinDB Backup is configured in ``/etc/twindb/twindb-backup.cfg``. See :ref:`usage` for details.

Configuration
-------------
Configuration is stored in ``/etc/twindb/twindb-backup.cfg``.
See https://twindb-backup.readthedocs.io/ for more details.

.. include:: ../AUTHORS.rst

Credits
-------

- This package was created with Cookiecutter_ and the `audreyr/cookiecutter-pypackage`_ project template.

- TwinDB Backup uses `Percona Xtrabackup`_ for MySQL backups.
- Contributors (in alphabetical order):

  * `Andrew Ernst <https://github.com/ernstae>`_
  * `Arda Beyazoğlu <https://github.com/ardabeyazoglu>`_
  * `Egor Lyutov <https://github.com/el4v>`_
  * `fonthead <https://github.com/fonthead>`_
  * `James Salzman <https://github.com/Jsalz2000>`_
  * `Maksym Kryva <https://github.com/mkryva>`_
  * `Manjot Singh <https://github.com/ManjotS>`_
  * `Michael Rikmas <https://github.com/catyellow>`_
  * `Ovais Tariq <https://github.com/ovaistariq>`_
  * `Pim Widdershoven <https://github.com/piwi91>`_

TwinDB Backup uses `Percona Xtrabackup`_ for MySQL backups.

.. _Cookiecutter: https://github.com/audreyr/cookiecutter
.. _`audreyr/cookiecutter-pypackage`: https://github.com/audreyr/cookiecutter-pypackage
.. _`Percona Xtrabackup`: https://www.percona.com/software/mysql-database/percona-xtrabackup
