.. _commands:

========
Commands
========

Run the tool as root. ``twindb-backup --help`` lists the commands, and ``--help`` after a command lists its options.

``backup``, ``ls``, ``restore file`` and ``share`` exit with 0 if they succeed, and with 1 if they fail. **For**
``restore mysql`` **and** ``verify mysql`` **the exit code 0 doesn't mean success:** see below what to check. Every
command exits with 2 if the command line is wrong, and with 78 if the configuration file doesn't exist.

Options of every command
~~~~~~~~~~~~~~~~~~~~~~~~

These come before the command, as in ``twindb-backup --debug ls``.

``--config PATH``
    Read this configuration file. The default is ``/etc/twindb/twindb-backup.cfg``.

``--debug``
    Print what the tool does, to find out why something fails. The output can have :ref:`passwords from my.cnf
    <status-passwords>`.

``--xtrabackup-binary PATH``
    Run this program instead of ``xtrabackup`` or ``mariabackup``. It overrides ``xtrabackup_binary`` in the ``[mysql]``
    section, which has to exist.

``--xbstream-binary PATH``
    The same for ``xbstream_binary``. Only ``clone mysql`` uses it.

``--version``
    Print the version of the tool and exit.

``--help``
    Print the usage and exit.

``backup``
~~~~~~~~~~

Make a backup now. This is what cron runs.

.. code-block:: console

    twindb-backup backup daily

It takes one argument, the interval: ``hourly``, ``daily``, ``weekly``, ``monthly`` or ``yearly``. The interval says
where the copy goes and which limit of the :ref:`retention <usage>` applies. The command does nothing if
``run_<interval>`` in ``[intervals]`` is ``no``. It prints nothing about a success, except for the lines that
:ref:`usage` lists under "Email from cron".

``--binlogs-only``
    Copy only the binary logs of MySQL. It still needs the interval.

``--lock-file PATH``
    Only one job at a time can hold this file. Another one waits. The default is ``/var/run/twindb-backup.lock``.

``ls``
~~~~~~

List the copies: first the local ones in ``keep_local_path``, then the ones on the destination, of all machines.

.. code-block:: console

    twindb-backup ls --type files

``--type TYPE``
    List only ``files``, ``mysql`` or ``binlog``.

``restore file``
~~~~~~~~~~~~~~~~

Restore a copy of files in a directory. :ref:`restore-files` shows how to use it.

.. code-block:: console

    twindb-backup restore file \
        s3://example-backups/db1/daily/files/_srv_example-2026-12-31_00_00_02.tar.gz \
        --dst /srv/restored

It takes one argument, the copy, as ``ls`` prints it. Without it, the command lists the copies and exits with 1.
If the copy is also in ``keep_local_path``, the tool restores it from there.

``--dst DIRECTORY``
    Restore there. The directory has to be new or empty. The default is the current one. An empty one keeps its mode, so
    other users may be able to read what is restored.

``restore mysql``
~~~~~~~~~~~~~~~~~

Restore a copy of MySQL in a directory, ready for a server to start with. An exit code of 0 isn't enough to know that it
succeeded: :ref:`restore-mysql` says what to check.

.. code-block:: console

    twindb-backup restore mysql \
        s3://example-backups/db1/daily/mysql/mysql-2026-12-31_00_00_02.xbstream.gz \
        --dst /srv/mysql-restored

It takes one argument, the copy, as ``ls`` prints it. Without it, the command lists the copies and exits with 1.

``--dst DIRECTORY``
    Restore there. The directory has to be new or empty. The default is the current one. An empty one keeps its mode, so
    other users may be able to read what is restored.

``--cache DIRECTORY``
    Keep the full copy in this directory, and take it from there the next time. It is useful if you restore several
    incremental copies of the same full one. The directory has to exist. The tool finds a copy in it only by the name of
    the file, which doesn't say the machine, and also finds one whose restore failed. So make a new directory for each
    machine and each full copy, use it only for the incremental ones, and delete it when a restore fails. A restore that
    takes the full copy from the cache has one ``completed OK!`` less.

``verify mysql``
~~~~~~~~~~~~~~~~

Restore a copy of MySQL, delete it, and print the result as JSON. The exit code is 0 also when the copy is bad:
:ref:`verify` says what to check.

.. code-block:: console

    twindb-backup verify mysql latest

It takes one argument: ``latest``, or a copy as ``ls`` prints it. Check ``backup_copy`` in the result. If the tool
doesn't know the copy that you named, it verifies another one.

``--dst DIRECTORY``
    Restore there. The default is a new directory in ``/tmp``, so ``/tmp`` needs the space. **The command deletes this
    directory in the end, with everything that is in it.**

``--hostname NAME``
    The machine that the copy is from. The default is the one that the command runs on. Don't use another one in this
    version: the command may verify a copy of the wrong machine and say that it is good.

``status``
~~~~~~~~~~

Print what the tool knows about the copies of a machine, as JSON. For MySQL, the output can have :ref:`passwords from
my.cnf <status-passwords>`.

.. code-block:: console

    twindb-backup status --type binlog

``--type TYPE``
    ``mysql``, the default, or ``binlog``. ``files`` fails in this version: use ``ls --type files``.

``--hostname NAME``
    The machine. The default is the one that the command runs on.

``share``
~~~~~~~~~

Print a link to a copy on S3, for somebody who has no access to the bucket.

.. warning::

    **This makes the copy readable for everybody on the Internet.** It gives the object the access ``public-read``, and
    doesn't take that back. The link expires, but the object stays public, and its address is easy to guess. Never share
    a copy that isn't encrypted.

.. code-block:: console

    twindb-backup share \
        s3://example-backups/db1/daily/files/_srv_example-2026-12-31_00_00_02.tar.gz.gpg

It takes one argument, the copy, as ``ls`` prints it. Without it, the command lists the copies and exits with 1. It
works only with S3, and has no options. The access key needs the permission ``s3:PutObjectAcl``. S3 refuses the command
for a bucket that blocks public access or has no access control lists, and `that is the default
<https://docs.aws.amazon.com/AmazonS3/latest/userguide/about-object-ownership.html>`_ for a new bucket.

The AWS CLI makes a link that expires and leaves the object private. This one works for an hour:

.. code-block:: console

    aws s3 presign \
        s3://example-backups/db1/daily/files/_srv_example-2026-12-31_00_00_02.tar.gz.gpg \
        --expires-in 3600

To make a shared copy private again:

.. code-block:: console

    aws s3api put-object-acl --bucket example-backups \
        --key db1/daily/files/_srv_example-2026-12-31_00_00_02.tar.gz.gpg \
        --acl private

``clone mysql``
~~~~~~~~~~~~~~~

Copy a running MySQL server to another machine, and make that one its replica. It doesn't use a backup.

.. code-block:: console

    twindb-backup clone mysql db1.example.com:3306 db2.example.com:3306 \
        --replication-user repl --replication-password XXXXX

It takes two arguments, the source and the destination, each as ``host:port``. The port is 3306 if you leave it out, and
the source is ``localhost:3306``.

The tool logs in to both machines with ``ssh_user`` and ``ssh_key`` from ``[ssh]``, and to MySQL with
``mysql_defaults_file`` from ``[mysql]``. Here ``ssh_user`` has to be root, because the command writes in ``/etc``. If
your backups use another user, make a configuration of its own for ``clone``, and name it with ``--config``. Both
machines need XtraBackup, ``sudo`` and ``ncat``, and the destination also ``netstat``. MySQL has to be stopped on the
destination, with an empty data directory. The command overwrites the configuration of MySQL there with that of the
source, and starts it.

The replication user has to exist on the source. The command uses ``CHANGE MASTER TO``, which MySQL 8.4 doesn't have any
more.

``--netcat-port PORT``
    The data goes over the network to this TCP port of the destination, or to the next free one. The default is 9990.
    The connection isn't encrypted.

``--compress``
    Compress the data on its way with ``gzip``.

``--replication-user NAME``
    The user that the replica logs in with. The default is ``repl``.

``--replication-password PASSWORD``
    Its password. The default is ``slavepass``. Set your own. **Every user of the machine can see it in the list of
    processes while the command runs**, and it stays in the history of your shell. Give the replication user a new
    password afterwards, on the source and in the settings of the replica.
