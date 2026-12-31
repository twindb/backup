.. _usage:

=============
Configuration
=============

**TwinDB Backup** reads its configuration from ``/etc/twindb/twindb-backup.cfg``. The file says what to back up, where
to store the copies and how long to keep them. The package installs an example. Edit it before the first backup.

This page describes each section of the file. An option that you leave out has its default.
:ref:`restore` shows how to get your files back, and :ref:`commands` lists the tool's commands.

The rules of the file:

* A comment is a line of its own that starts with ``#`` or ``;``. Don't put one after a value: it becomes a part of the
  value.
* Write ``%%`` for a ``%`` in a value, for example in a password or in an Azure connection string.
* Don't quote values. The only quotes that you need are around a directory with a space in ``backup_dirs``.
* Check the spelling of the options. ``[s3]``, ``[az]`` and ``[ssh]`` refuse one that the tool doesn't know. Other
  sections ignore it without a warning.

Backup Source
~~~~~~~~~~~~~

The ``[source]`` section says what to back up: directories, MySQL or both.

``backup_dirs`` is a list of directories, separated by spaces. Put quotes around a directory that has a space in its
name, as in ``/etc "/srv/my files"``. With the destination `SSH`_ that doesn't work, and the backup fails: back up the
directory above it instead.

``backup_mysql`` turns the MySQL backup on. It also needs the section `MySQL`_. The default is ``no``.

.. code-block:: ini

    [source]
    backup_dirs = /etc /root /home
    backup_mysql = no

``tar_options`` adds options to the ``tar`` command that archives the directories. For example, this skips the files
that the ``.gitignore`` files in your directories list:

.. code-block:: ini

    [source]
    backup_dirs = /etc /root /home
    tar_options = --exclude-vcs-ignores

If GNU tar exits with status 1 while creating an archive, TwinDB Backup keeps
the archive, logs a warning with the source directory and any tar diagnostics,
and continues with the next directory. Check the warning before relying on
the copy. A file that changed or vanished during the backup may be incomplete
or missing from the archive. A tar exit status of 2 or higher stops the run.

Backup Destination
~~~~~~~~~~~~~~~~~~

``backup_destination`` in the ``[destination]`` section says where to store the copies. Each destination has a section
with its settings:

=======  ====================  =======================
Value    Destination           Settings
=======  ====================  =======================
``s3``   Amazon S3             `Amazon S3`_
``az``   Azure Blob Storage    `Azure Blob Storage`_
``gcs``  Google Cloud Storage  `Google Cloud Storage`_
``ssh``  A server with SSH     `SSH`_
=======  ====================  =======================

.. warning::

    This version restores only from S3 and from the local copies in ``keep_local_path``. Backups to Azure, Google Cloud
    Storage and SSH work, but you have to restore them without the tool: :ref:`restore-by-hand` shows how.

    It also deletes all old copies only on S3. `Retention Policy`_ says what you have to do elsewhere.

``keep_local_path`` is optional. If it is set, the tool also keeps a copy on this machine, in that directory. A restore
takes it from there and doesn't download it. `Local Retention Policy`_ says how many it keeps.
Only root can read the local copies, because a backup has files such as ``/etc/shadow``: the tool creates them with mode
0600, and the directories that it makes for them with mode 0700. It doesn't change the mode of what is there already.

.. code-block:: ini

    [destination]
    backup_destination = s3
    keep_local_path = /var/backup/local

Compression
-----------

The tool compresses each copy. ``program`` in the ``[compression]`` section is ``gzip``, ``pigz``, ``bzip2`` or
``lbzip2``. The default is ``gzip``. The package installs only ``gzip``, so install another one yourself.

``pigz`` and ``lbzip2`` use several processors. ``threads`` is the number of threads, by default one less than the
machine has processors. ``level`` is the compression level, from 1, the fastest, to 9, the smallest.

.. code-block:: ini

    [compression]
    program = pigz
    threads = 4
    level = 9

With ``bzip2`` and ``lbzip2``, this version makes copies of files that ``twindb-backup restore file`` can't read. You
have to restore them as :ref:`restore-by-hand` describes. MySQL copies aren't affected.

Amazon S3
~~~~~~~~~

The ``[s3]`` section has the bucket and the access key of an AWS user.

.. code-block:: ini

    [s3]
    AWS_ACCESS_KEY_ID = XXXXX
    AWS_SECRET_ACCESS_KEY = YYYYY
    AWS_DEFAULT_REGION = us-east-1
    BUCKET = example-backups

The access key is required, also on an EC2 instance: the tool doesn't use the role of the instance.
Give the user this policy, with the name of your bucket:

.. code-block:: json

    {
        "Version": "2012-10-17",
        "Statement": [
            {
                "Effect": "Allow",
                "Action": "s3:ListBucket",
                "Resource": "arn:aws:s3:::example-backups"
            },
            {
                "Effect": "Allow",
                "Action": [
                    "s3:GetObject",
                    "s3:PutObject",
                    "s3:DeleteObject"
                ],
                "Resource": "arn:aws:s3:::example-backups/*"
            }
        ]
    }

Only the ``share`` command needs more, ``s3:PutObjectAcl``. Read what it does in :ref:`commands` before you allow it.

Set ``<interval>_storage_class`` in ``[s3]`` to choose a storage class for new
file and MySQL backups. Use the S3 class name, such as ``STANDARD_IA`` or
``DEEP_ARCHIVE``. Omit the option to use the S3 default (Standard).
Status files and binary logs use the default. Existing objects stay in
their current storage class.

Keep every monthly backup in Glacier Deep Archive
-------------------------------------------------

This example keeps the latest seven daily and four weekly backups in
Standard and all monthly backups in Deep Archive. Replace the source path,
bucket and credential placeholders before use.

.. code-block:: ini

    [source]
    backup_dirs = /srv/example
    backup_mysql = no

    [destination]
    backup_destination = s3

    [s3]
    AWS_ACCESS_KEY_ID = XXXXX
    AWS_SECRET_ACCESS_KEY = YYYYY
    AWS_DEFAULT_REGION = us-east-1
    BUCKET = example-backups
    monthly_storage_class = DEEP_ARCHIVE

    [intervals]
    run_hourly = no
    run_daily = yes
    run_weekly = yes
    run_monthly = yes
    run_yearly = no

    [retention]
    hourly_copies = 24
    daily_copies = 7
    weekly_copies = 4
    monthly_copies = all
    yearly_copies = 3

    [retention_local]
    hourly_copies = 1
    daily_copies = 1
    weekly_copies = 0
    monthly_copies = 0
    yearly_copies = 0

The example sets every limit, also those of the intervals that don't run and of local copies, which it doesn't keep.
Each limit that you leave out is a warning in every run, and cron mails the warnings.

S3 can't read an archived copy until you request it. :ref:`restore-glacier` describes how.

TwinDB Backup verifies the upload using object metadata.
It does not start retrieval or change bucket lifecycle rules.
Check those rules separately if you want to keep objects indefinitely.

Weekly and monthly S3 file copies
---------------------------------

For the file-only example above, keep ``run_daily``, ``run_weekly`` and
``run_monthly`` enabled. In ``/etc/cron.d/twindb-backup``, use just this
schedule for those three intervals.

.. code-block:: text

    PATH=/usr/local/bin:/usr/bin:/bin
    @daily root twindb-backup backup daily

After each successful daily file upload, TwinDB Backup looks for a weekly
and a monthly archive for that host and source. Weeks start at midnight
on Sunday, matching ``@weekly``. Months start at midnight on the first.
Both use the host-local start time in the archive name, even if the upload
finishes after midnight. Run cron and the backup process in the same time zone.

For example, suppose the host was off on Sunday, November 1, 2026. Monday's
daily run can fill both gaps from the November 2 upload. Tuesday's run sees
both copies and only uploads its daily archive. A scheduled copy already
in that period also counts. A week or month with no successful daily upload
gets no automatic copy.

S3 copies the object within the bucket, using multipart copy when needed.
The new key changes only the interval, keeping the timestamp, compression
and any GPG encryption. Each copy uses its target storage class or the S3
default. Keep daily objects immediately readable, for example in Standard.
A daily object in Glacier Flexible Retrieval or Deep Archive requires
retrieval before S3 can copy it. Source paths must have distinct archive
names. For example, ``/srv/a_b`` and ``/srv/a/b`` both become ``_srv_a_b``.

Once the current copy exists, TwinDB Backup applies that interval's remote
retention. If deletion fails, the other interval still runs and the job
reports failure before daily pruning. The next daily run retries retention
without duplicating a current copy. Zero deletes
even the new copy, so use ``run_weekly = no`` or ``run_monthly = no`` to
skip that interval entirely. If a copy fails, the other interval is still
attempted. The job reports failure and retains the daily source and the
failed interval's older copies. Correct the error and rerun the daily job
in the same period. It uploads a fresh daily archive and fills only gaps.

**Upgrading an existing schedule.** Explicit jobs still archive and upload
files, so leaving them scheduled alongside automatic copies can duplicate
work. Remove the weekly and monthly cron entries only for S3 files covered
by the daily job. The interval switches also control explicit jobs.
Omitted switches default to enabled, even in a partial ``[intervals]`` section.

* Keep explicit weekly and monthly jobs when required for MySQL, other
  destinations, or files without a daily job. MySQL full and incremental
  chains and binlog jobs follow their existing schedules.
* To separate mixed jobs, use ``twindb-backup --config /path/to/files.cfg
  backup daily`` for S3 files with ``backup_mysql = no`` and no ``[mysql]``
  section. Use a separate configuration without ``backup_dirs`` for MySQL
  and its required intervals. Keep the same job lock.
* Automatic copies are remote only. To keep weekly or monthly local files
  under ``keep_local_path``, retain the corresponding explicit job and
  schedule it before the daily job to avoid an extra S3 copy. Local limits
  apply only to the interval run explicitly.
* Keep any required hourly and yearly jobs. Neither is filled from daily files.

Azure Blob Storage
~~~~~~~~~~~~~~~~~~

The ``[az]`` section has the connection string of a storage account and the name of a container. The tool creates the
container if it isn't there.

.. code-block:: ini

    [az]
    connection_string = DefaultEndpointsProtocol=https;AccountName=ACCOUNT_NAME;AccountKey=ACCOUNT_KEY;EndpointSuffix=core.windows.net
    container_name = example-backups
    remote_path = /backups/mysql

``remote_path`` is a directory in the container. It is optional. The default is ``/``.

**Also set every limit in** ``[retention]`` **to** ``all``, as `Retention Policy`_ describes: this version can't delete
copies on Azure.

A connection string with a shared access signature (SAS) has ``%`` characters. Double each of them: ``sig=a%2Fb``
becomes ``sig=a%%2Fb``.

Google Cloud Storage
~~~~~~~~~~~~~~~~~~~~

The ``[gcs]`` section has the name of a bucket and the path to the JSON key file of a service account that can read and
write it.

.. code-block:: ini

    [gcs]
    GC_CREDENTIALS_FILE = /etc/twindb/gcs-key.json
    BUCKET = example-backups

**Also set every limit in** ``[retention]`` **to** ``all``, as `Retention Policy`_ describes: this version can't delete
copies on Google Cloud Storage.

The tool also knows ``GC_ENCRYPTION_KEY``, but this version does nothing with it. To encrypt the copies with a key of
your own, use `Encryption`_.

SSH
~~~

The ``[ssh]`` section has the server and the directory there that stores the copies.

Make a user on the server for the backups, and not more: the tool doesn't need root there. The user has to own the
directory, and nobody else should be able to read it, because a backup has files such as ``/etc/shadow``. On the server,
as root:

.. code-block:: console

    useradd --create-home twindb
    install -d -m 700 -o twindb -g twindb /srv/backups

The tool logs in with a key, never with a password. Make one with ssh-keygen_ on the machine to back up, without a
passphrase, and add the public key to ``/home/twindb/.ssh/authorized_keys`` on the server. Use an Ed25519, ECDSA or RSA
key. DSA keys don't work. The server must support SHA-2 signatures and key exchange, as OpenSSH 7.2 and newer do.

.. code-block:: ini

    [ssh]
    backup_host = backup.example.com
    backup_dir = /srv/backups
    ssh_user = twindb
    ssh_key = /root/.ssh/id_ed25519
    port = 22

.. warning::

    The tool accepts any host key. It doesn't notice that another machine answers in place of your server, and sends it
    the backup. Use SSH only in a network that you trust, or encrypt the copies as `Encryption`_ describes.

MySQL
~~~~~

The tool backs up MySQL, Percona Server, Percona XtraDB Cluster and MariaDB, on the machine where the server runs. It
needs a program to do so, which the package doesn't bring. Install the version that belongs to your server:

* `Percona XtraBackup`_ for MySQL, Percona Server and Percona XtraDB Cluster. The tool runs its ``xtrabackup`` and
  ``xbstream``.
* `mariadb-backup`_ for MariaDB. The tool runs its ``mariabackup`` and ``mbstream``.

Set ``backup_mysql = yes`` in ``[source]``, and add the ``[mysql]`` section:

.. code-block:: ini

    [mysql]
    mysql_defaults_file = /etc/twindb/my.cnf
    full_backup = daily
    expire_log_days = 7

``mysql_defaults_file`` is a file with the user and the password that the tool logs in with. Percona lists the
`privileges`_ that the user needs. Only root should be able to read the file:

.. code-block:: text

    [client]
    user = backup
    password = XXXXX

``full_backup`` is the shortest interval that makes full copies. With ``daily``, the default, hourly copies are
incremental: they have what changed since the last full copy. With ``weekly``, daily copies are incremental too.

**With MariaDB, set** ``full_backup = hourly``. Then every copy is full. This version makes incremental copies of
MariaDB too, but can't restore them: see :ref:`restore-mysql-by-hand`.

**If you back up only files, leave the** ``[mysql]`` **section out.** With the section, every run copies the binary
logs, also with ``backup_mysql = no``. If there is no server, each run uploads the files, and then fails because it
can't connect to MySQL.

If the program isn't in the ``PATH``, set its path. ``xtrabackup_binary`` is for backups and restores, for MariaDB too.
``xbstream_binary`` is only for the ``clone`` command. A restore looks for ``xbstream`` or ``mbstream`` in the ``PATH``.

.. code-block:: ini

    [mysql]
    mysql_defaults_file = /etc/twindb/my.cnf
    xtrabackup_binary = /opt/xtrabackup/bin/xtrabackup
    xbstream_binary = /opt/xtrabackup/bin/xbstream

Binary logs
-----------

The binary logs have every change since a copy was made. With them you can go forward from the copy to a moment of your
choice: see :ref:`restore-binlogs`. So what you can lose is what happened after the last time that the tool copied them.

Every backup run copies the new binary logs. ``--binlogs-only`` copies nothing else, so it can run more often than an
incremental backup. This ``/etc/cron.d/twindb-backup`` copies them every five minutes:

.. code-block:: text

    PATH=/usr/local/bin:/usr/bin:/bin
    */5 * * * * root flock -n /run/twindb-binlogs.lock twindb-backup backup --binlogs-only hourly
    @hourly  root twindb-backup backup hourly
    @daily   root twindb-backup backup daily
    @weekly  root twindb-backup backup weekly
    @monthly root twindb-backup backup monthly
    @yearly  root twindb-backup backup yearly

Its ``PATH`` line lets cron find the tool where :ref:`installation` puts it.

Only one job of the tool runs at a time. Another one waits until it is done. During a long backup, a new job every five
minutes would add up to many that wait, and each needs memory. ``flock -n`` prevents that: while one of these jobs waits
or runs, the next one doesn't start. Its lock file must not be the one of the tool, ``/run/twindb-backup.lock``.
``run_hourly = no`` in ``[intervals]`` also stops the job with ``--binlogs-only hourly``.

cron ignores the whole file if it doesn't understand one line of it, and then no backup runs. After you edit the file,
check the system log for an error of cron.

``expire_log_days`` is the number of days to keep the copies of the binary logs. The default is 7. In this version it
works only with ``gzip`` or ``pigz`` and without encryption. Otherwise the old copies stay, and you have to delete them.
It never deletes the local copies of the binary logs, in the directory ``binlog`` under ``keep_local_path``. Delete old
ones there yourself.

Encryption
~~~~~~~~~~

The tool encrypts the copies with GPG_ if the configuration has a ``[gpg]`` section. It encrypts a copy before it stores
it anywhere, so the copy is encrypted on its way, on the destination and in ``keep_local_path``. Its name ends with
``.gpg``.

**The status of the MySQL backups isn't encrypted.** The tool stores it in the file ``status``, next to the copies of
each machine, on the destination and in ``keep_local_path``. It has the content of ``/etc/my.cnf``,
``/etc/mysql/my.cnf`` and the files that they include, only encoded with base64. So whoever can read the destination can
read the passwords in these files. Keep passwords out of these files. The file that ``mysql_defaults_file`` names isn't
in the status, unless one of them includes it.

It takes a pair of keys. The public key encrypts, and is all that a machine needs to make backups. The secret key
decrypts. **Without the secret key, nobody can restore the backups.** Keep it in a safe place that isn't on the machine.

Make the keys on a machine that you trust:

.. code-block:: console

    gpg --quick-generate-key backup@example.com default default never
    gpg --armor --output public.asc --export backup@example.com
    gpg --armor --output secret.asc --export-secret-keys backup@example.com

On the machine to back up, install ``gpg``, and import the public key as root:

.. code-block:: console

    gpg --import public.asc

Then add the section. ``recipient`` is the name of the key, and ``keyring`` is the file where ``gpg`` keeps public keys:

.. code-block:: ini

    [gpg]
    keyring = /root/.gnupg/pubring.kbx
    recipient = backup@example.com

The copies from before stay as they are, unencrypted. Check that they go away in time: `Retention Policy`_ says which
copies the tool deletes, and which ones you have to delete.

:ref:`restore-encrypted` shows how to restore. After you change to a new key, keep the old public key in ``keyring``,
and the old secret key, for as long as you have backups encrypted to it.

You can omit ``secret_keyring`` or leave it empty. `GnuPG 2.1 and later
<https://gnupg.org/faq/whats-new-in-2.1.html>`_ ignore ``--secret-keyring``.
For older versions that use a separate secret keyring, set ``secret_keyring``
in ``[gpg]`` to its path.

Retention Policy
~~~~~~~~~~~~~~~~

Use ``[retention]`` for remote copies and ``[retention_local]`` for local
copies. Each interval in each section has its own limit. A positive count
keeps the newest copies up to that count. **Zero deletes every copy** of
that interval. Set the count to ``all`` (case insensitive) to skip deletion.
Invalid values, including negative counts, stop pruning before either
policy deletes files. A limit that you leave out in either section has its default from this example,
and every run warns about it.

.. code-block:: ini

    [retention]
    hourly_copies = 24
    daily_copies = 7
    weekly_copies = 4
    monthly_copies = 12
    yearly_copies = 3

**Outside S3, this version doesn't delete all old copies.** You have to delete the others, or the destination fills up:

=============================  =================  =================
Destination                    Copies of files    Copies of MySQL
=============================  =================  =================
Amazon S3                      The tool deletes   The tool deletes
SSH                            You delete         The tool deletes
Azure, Google Cloud Storage    You delete         You delete
=============================  =================  =================

**With SSH**, a job on the server can delete them. For example, this deletes daily copies of files that are older than a
week:

.. code-block:: console

    find /srv/backups/*/daily/files -type f -mtime +7 -delete

**Such a command looks only at the age. If the backups stop, it deletes the last good copies too.** The tool's own
retention doesn't: it keeps the newest ones, however old they are. So check often that new copies arrive, and stop the
deletion when they don't.

**With Azure and Google Cloud Storage, set every limit in** ``[retention]`` **to** ``all``. With a number, a run tries
to delete the old copies of its interval when there are more. On Google Cloud Storage that fails, and on Azure if
``remote_path`` is set, and the run fails with it. So with ``daily_copies = 7``, each daily run fails from the eighth
on. The hourly runs may still succeed, so don't take them as a sign that the daily ones work.

.. code-block:: ini

    [retention]
    hourly_copies = all
    daily_copies = all
    weekly_copies = all
    monthly_copies = all
    yearly_copies = all

Then delete old copies with a lifecycle rule of the bucket or the storage account. **It also looks only at the age, and
deletes the last good copies if the backups stop.** Check that new ones arrive, as with SSH. An incremental copy of
MySQL needs its full copy, so keep the full ones for longer.

Local Retention Policy
~~~~~~~~~~~~~~~~~~~~~~

If ``keep_local_path`` is set in `Backup Destination`_, the tool applies ``[retention_local]`` to the local copies.
These limits keep one hourly and one daily copy, and no older ones:

.. code-block:: ini

    [retention_local]
    hourly_copies = 1
    daily_copies = 1
    weekly_copies = 0
    monthly_copies = 0
    yearly_copies = 0

If the destination isn't S3, this version counts the local copies of two directories together when one name begins with
the other, such as ``/srv/a`` and ``/srv/a_b``. Then it can delete every local copy of ``/srv/a``. The copies on the
destination aren't affected.

Running Intervals
~~~~~~~~~~~~~~~~~

cron starts a job for each interval: hourly, daily, weekly, monthly and yearly. ``no`` in the ``[intervals]`` section
makes the job of an interval do nothing. The default is ``yes``.

.. code-block:: ini

    [intervals]
    run_hourly = yes
    run_daily = yes
    run_weekly = yes
    run_monthly = yes
    run_yearly = yes

See `Weekly and monthly S3 file copies`_ before scheduling explicit jobs
alongside daily S3 file backups.

Monitoring
~~~~~~~~~~

A backup job exits with 0 if it succeeded, and with another code if it failed. There are two ways to hear about it: the
mail that cron sends, and metrics.

Email from cron
---------------

cron mails what a job prints to the address in ``MAILTO``. Define it in ``/etc/cron.d/twindb-backup``, before the jobs.
The machine needs a mail server, such as Postfix. Without one, cron drops the output.

.. code-block:: text

    MAILTO=alerts@example.com
    PATH=/usr/local/bin:/usr/bin:/bin
    @hourly  root twindb-backup backup hourly
    @daily   root twindb-backup backup daily
    @weekly  root twindb-backup backup weekly
    @monthly root twindb-backup backup monthly
    @yearly  root twindb-backup backup yearly

A job that fails prints the reason. But a mail doesn't always mean a failure. A job that succeeds also prints:

* a warning for each limit that ``[retention]`` or ``[retention_local]`` leaves out. Set all of them to avoid it;
* a warning if a file changed while ``tar`` read it;
* a line for each weekly and monthly copy that the daily job makes on S3;
* ``Can't connect to MySQL server on 127.0.0.1``, twice, when it backs up MySQL or Percona Server without Galera. This
  version prints that although it did connect. If the server really doesn't answer, the job exits with 1.

And no mail doesn't mean success: cron may not run at all. Check now and then that ``twindb-backup ls`` has new copies.
Metrics help with that too.

Metrics
-------

The tool can send four metrics. Each is the time in seconds that a backup or a restore took:

* ``twindb.files.backup_time``
* ``twindb.files.restore_time``
* ``twindb.mysql.backup_time``
* ``twindb.mysql.restore_time``

Each metric is about one step of a job. The tool sends ``twindb.files.backup_time`` when the files are copied, and
``twindb.mysql.backup_time`` when MySQL is copied. The job can still fail after that, for example when it copies the
binary logs. So a metric that arrives doesn't mean that the job succeeded. If one doesn't arrive for longer than the
time between two backups, something is wrong. To notice every failure, also check the exit code of the job or read the
mail from cron. Don't rely on ``twindb.mysql.restore_time`` either: this version also sends it after some restores that
failed, as :ref:`restore-mysql` describes.

The ``[export]`` section says where to send them.

**Datadog.** The tool sends the metrics to a Datadog agent on the same machine, with DogStatsD_ on UDP port 8125. The
agent sends them on to Datadog. Without the agent they are lost, and nothing says so. The tool needs values for both
keys to start, but the agent has its own key.

.. code-block:: ini

    [export]
    transport = datadog
    api_key = XXXXX
    app_key = YYYYY

**StatsD.** The tool sends the metrics to a StatsD server over UDP, as timers. StatsD reads timers as milliseconds, but
the values are seconds. Both options are required.

.. code-block:: ini

    [export]
    transport = statsd
    statsd_host = 127.0.0.1
    statsd_port = 8125

.. _ssh-keygen: https://man.openbsd.org/ssh-keygen
.. _GPG: https://www.gnupg.org/
.. _Percona XtraBackup: https://docs.percona.com/percona-xtrabackup/
.. _privileges: https://docs.percona.com/percona-xtrabackup/8.0/privileges.html
.. _mariadb-backup: https://mariadb.com/docs/server/server-usage/backup-and-restore/mariadb-backup
.. _DogStatsD: https://docs.datadoghq.com/extend/dogstatsd/
