=============
TwinDB Backup
=============


.. image:: https://github.com/twindb/backup/actions/workflows/makefile.yml/badge.svg
    :target: https://github.com/twindb/backup/actions/workflows/makefile.yml
    :alt: Tests

.. image:: https://app.readthedocs.org/projects/twindb-backup/badge/?version=stable
    :target: https://twindb-backup.readthedocs.io/en/stable/
    :alt: Documentation Status

TwinDB Backup backs up files and MySQL databases from a Linux server to Amazon S3, Azure Blob Storage, Google Cloud
Storage or another server with SSH. cron runs it. It compresses each copy, and encrypts it if you want.

The `documentation <https://twindb-backup.readthedocs.io/en/stable/>`_ describes the configuration, the commands, and
how to get your files or your database back.


Features
--------

What it backs up:

- Files and directories, as ``tar`` archives
- MySQL, Percona Server and Percona XtraDB Cluster, with full and incremental copies
- MariaDB, with full copies
- The binary logs of these servers, as often as cron runs that job

What it does with the copies:

- Compresses them with gzip, pigz, bzip2 or lbzip2
- Encrypts them with GPG before they leave the machine, so they are encrypted in transit and at rest. The machine needs
  only the public key. The status files aren't encrypted: for MySQL they have the content of the server's ``my.cnf``
  files
- On S3, keeps as many hourly, daily, weekly, monthly and yearly copies as you choose, and deletes older ones. On the
  other destinations you have to delete some or all of the old copies in this version
- Keeps a local copy too, with its own limits, if you want one
- On S3, makes the weekly and monthly copies of files from the daily one, also if the machine was off on Sunday or on
  the first of the month
- On S3, stores each interval in the storage class that you choose, for example monthly copies in Glacier Deep Archive

Restoring and monitoring:

- Restores files and MySQL from S3 or from the local copy. A copy of files is a ``tar`` archive, so you can also restore
  it without the tool. Copies on Azure, Google Cloud Storage and SSH need that in this version
- Restores a MySQL copy on trial, and says how long that took
- Sends the time that each backup and restore took to Datadog or StatsD


How do I get set up?
--------------------

Each release has a .deb for Ubuntu 24.04 (noble) on amd64, with its own Python and Python packages.
For other systems, the upgrade from 3.3.0 and more details see
`Installation <https://twindb-backup.readthedocs.io/en/stable/installation.html>`_.

Installing TwinDB Backup
~~~~~~~~~~~~~~~~~~~~~~~~

Download the package from the assets of the `release <https://github.com/twindb/backup/releases>`_, and install it
as root. Releases up to 3.3.0 don't have it.

.. code-block:: console

    # Download the package
    curl -fLO "https://github.com/twindb/backup/releases/download/3.3.0/twindb-backup_3.3.0-1_amd64.deb"
    # Install TwinDB Backup
    apt install ./twindb-backup_3.3.0-1_amd64.deb

The tool is ``/usr/bin/twindb-backup``. The package creates the configuration file ``/etc/twindb/twindb-backup.cfg``
and the cron configuration ``/etc/cron.d/twindb-backup``, unless they exist, and never changes them afterwards.

Only database backups need more: install `Percona XtraBackup`_ for MySQL or `mariadb-backup`_ for MariaDB, in the
version that belongs to your server.

If 3.3.0 is installed, install the package over it. **Never purge 3.3.0:** its purge script deletes both files.

Configuring TwinDB Backup
~~~~~~~~~~~~~~~~~~~~~~~~~

Edit the configuration file before the first backup. It says what to back up, where to store the copies and how long to
keep them. The `configuration page <https://twindb-backup.readthedocs.io/en/stable/usage.html>`_ describes each option.

Then make a backup, and look at the copy:

.. code-block:: console

    twindb-backup backup daily
    twindb-backup ls

Restore it once before you rely on it.

Credits
-------

- This package was created with Cookiecutter_ and the `cookiecutter-pypackage`_ project template.
- Contributors (in alphabetical order):

  * `Andrew Ernst <https://github.com/ernstae>`_
  * `Arda Beyazoğlu <https://github.com/ardabeyazoglu>`_
  * `Egor Lyutov <https://github.com/el4v>`_
  * `fonthead <https://github.com/fonthead>`_
  * `James Salzman <https://github.com/Jsalz2000>`_
  * Maksym Kryva
  * `Manjot Singh <https://github.com/ManjotS>`_
  * `Michael Rikmas <https://github.com/catyellow>`_
  * `Ovais Tariq <https://github.com/ovaistariq>`_
  * `Pim Widdershoven <https://github.com/piwi91>`_

.. _Cookiecutter: https://github.com/cookiecutter/cookiecutter
.. _`cookiecutter-pypackage`: https://github.com/audreyfeldroy/cookiecutter-pypackage
.. _`Percona XtraBackup`: https://docs.percona.com/percona-xtrabackup/
.. _`mariadb-backup`: https://mariadb.com/docs/server/server-usage/backup-and-restore/mariadb-backup
