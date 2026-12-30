.. _usage:

=====
Usage
=====

Once the ``twindb-backup`` package is installed you need to edit configuration file ``/etc/twindb/twindb-backup.cfg``.
The configuration defines what has to be backed up, where to and all other options.

Let's review each configuration section.

Backup Source
~~~~~~~~~~~~~

``[source]`` section defines what to backup.

**TwinDB Backup** supports backing up MySQL database and local directories .


In ``backup_dirs`` you specify which directories to backup. Each directory is separated by a white space.
If the directory contains spaces it must be quoted..


``backup_mysql`` tells whether the tool should backup MySQL or not.

.. code-block:: ini

    [source]

    backup_dirs = /etc /root /home "/path/to/important files"
    backup_mysql = yes

When you back up files, ``tar_options`` might be useful. It's a string that is passed to the ``tar`` command.
Personally, I added it to skip files ``.gitignore`` would ignore.

.. code-block:: ini

    [source]

    backup_dirs = /etc /root /home "/path/to/important files"
    tar_options = --exclude-vcs-ignores

If GNU tar exits with status 1 while creating an archive, TwinDB Backup keeps
the archive, logs a warning with the source directory and any tar diagnostics,
and continues with the next directory. Check the warning before relying on
the copy. A file that changed or vanished during the backup may be incomplete
or missing from the archive. A tar exit status of 2 or higher stops the run.


Backup Destination
~~~~~~~~~~~~~~~~~~

The ``[destination]`` section specifies where to store backup copies.

``backup_destination`` can be either ``ssh`` (if you want to store backups on a remote SSH server),
``s3`` (if you want to store backups in Amazon S3), ``az`` (if the backup should be stored in Azure Blob Storage), or ``gcs`` (if the backup should be stored in Google Cloud).

In the optional ``keep_local_path`` you can specify a local path where the tool will store a local copy of the backup.
It's useful if you want to stream a MySQL backup to S3 and would like to keep a local copy as well.
Only root can read the local copies, because a backup has files such as ``/etc/shadow``: the tool creates them with mode
0600, and the directories that it makes for them with mode 0700. It doesn't change the mode of what is there already.

.. code-block:: ini

    [destination]

    backup_destination = ssh
    keep_local_path = /var/backup/local

Compression
-----------

In the ``[compression]`` section you can specify compression method such as gzip, pigz, bzip2 and lbzip2.
You can use parallel compression by using pigz or lbzip2, and specify number of threads to use in parallel.
Number of threads defaults to number of cores minus one, if not specified.
Level specifies the compression level from 1 to 9. By default the tool uses gzip for compression.

.. code-block:: ini

    [compression]

    program = pigz
    threads = 4
    level = 9

Amazon S3
~~~~~~~~~

In the ``[s3]`` section you specify Amazon credentials as well as an S3 bucket where to store backups.

.. code-block:: ini

    [s3]

    AWS_ACCESS_KEY_ID = XXXXX
    AWS_SECRET_ACCESS_KEY = YYYYY
    AWS_DEFAULT_REGION = us-east-1
    BUCKET = twindb-backups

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
    daily_copies = 7
    weekly_copies = 4
    monthly_copies = all

TwinDB Backup verifies the upload using object metadata. If S3 reports
that a copy is archived during a restore, the command exits with an error
and prints the object URI. In the S3 console, select that object and
request a Glacier restore. Choose a retrieval period long enough for the
recovery. Wait for retrieval to finish, then retry the same TwinDB Backup
restore command while the temporary copy is available. For an incremental
MySQL backup, the full parent may also need retrieval.

TwinDB Backup does not start retrieval or change bucket lifecycle rules.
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
~~~~~~~~~~~~~~~~~~~~

In the ``[az]`` section you specify Azure credentials as well as Azure Blob Storage container where to store backups.

.. code-block:: ini

    [az]

    connection_string = "DefaultEndpointsProtocol=https;AccountName=ACCOUNT_NAME;AccountKey=ACCOUNT_KEY;EndpointSuffix=core.windows.net"
    container_name = twindb-backups
    remote_path = /backups/mysql # optional


Google Cloud Storage
~~~~~~~~~~~~~~~~~~~~

In the ``[gcs]`` section you specify Google credentials as well as cloud storage bucket where to store backups.

.. code-block:: ini

    [gcs]

    GC_CREDENTIALS_FILE = XXXXX
    BUCKET = twindb-backups

SSH Settings
~~~~~~~~~~~~

If your backup destination is an SSH server, you specify the ssh parameters in ``[ssh]`` section.
It is assumed you configured `SSH keys authentication`_. It will not work if you need to enter a password to login to ``backup_host``.
Use an Ed25519, ECDSA or RSA key. DSA keys don't work. The server must support SHA-2 signatures
and key exchange, as OpenSSH 7.2 and newer do.

.. code-block:: ini

    [ssh]

    backup_host = 127.0.0.1
    backup_dir = /path/to/directory_with_backups
    ssh_user = root
    ssh_key = /root/.ssh/id_rsa
    port = 22


MySQL
~~~~~

XtraBackup needs to connect to MySQL. In the ``[mysql]`` section you specify a defaults file with user and password.

It also tells the tool how often it should take full copies. By default it will take the full copy daily.
if so, the hourly copies will be incremental. If ``full_backup`` is set to ``weekly`` then the tool will take full
backups every week, and daily and hourly copies will be incremental.


The ``expire_log_days`` options specifies the retention period for MySQL binlogs. By default it's seven days.

.. code-block:: ini

    [mysql]

    mysql_defaults_file = /etc/twindb/my.cnf
    full_backup = daily
    expire_log_days = 7

Backing up MySQL Binlog
-----------------------

Every time **TwinDB Backup** runs it also copies MySQL binary log. However you
probably want to copy binlogs more often than the incremental backup runs.
It's not feasible to run incremental backup let's say every five minutes.

To keep `Recovery Point Objective`_ minimal it is recommended take incremental copies every hour
and additionally copy binlogs every five minutes. The cron configuration should look like this.
Its ``PATH`` line lets cron find the tool where :ref:`installation` puts it.

.. code-block:: console

    PATH=/usr/local/bin:/usr/bin:/bin
    */5      root twindb-backup backup --binlogs-only hourly
    @hourly  root twindb-backup backup hourly
    @daily   root twindb-backup backup daily
    @weekly  root twindb-backup backup weekly
    @monthly root twindb-backup backup monthly
    @yearly  root twindb-backup backup yearly


Encryption
~~~~~~~~~~
The tool uses GPG_ for encrypting/decrypting backup copies.
To enable encryption add ``[gpg]`` section to the configuration file.
It's your responsibility to generate and manage the encryption key.

.. code-block:: ini

    [gpg]

    keyring = /root/.gnupg/pubring.kbx
    recipient = backupuser@youdomain.com

With both ``[gpg]`` and ``keep_local_path`` set, TwinDB Backup compresses and
encrypts each backup once. The retained file has the same relative name,
``.gpg`` suffix and encrypted contents as the uploaded copy.

File restores look for the exact backup name under ``keep_local_path`` first.
If the copy is missing, TwinDB Backup reads from the configured destination.
With ``[gpg]`` enabled, it decrypts either source before extraction. A decryption
failure stops the restore without a plaintext retry.

A file restore that fails exits with a non-zero code. It says which directory is
incomplete, and its last line has the reason. The directory may still hold the
files that were extracted before the failure, so don't rely on it: empty it before
you try again.

For a local MySQL incremental restore, TwinDB Backup uses the cached full
backup when available. Otherwise it looks for the full backup by its exact
local name and fetches it from the destination if missing.

Older local copies written before encryption remain unencrypted and subject
to normal retention. They do not match requests for the corresponding
``.gpg`` files. To restore an older unencrypted file backup, select its actual
name and use a restore configuration without ``[gpg]``.

To restore a backup, the user running the restore must have access to the
matching private key through their GnuPG home directory (``~/.gnupg`` by
default, or the directory specified by ``GNUPGHOME``). ``gpg`` uses that key
only if the matching public key is in ``keyring``. So after you change to a new
key, keep the old public key there for as long as you have backups encrypted to it.
``gpg`` also needs ``gpg-agent``, which is a package of its own on Ubuntu.

If one of them isn't there, the last line of the restore says so and names the key:
the key ID in the backup and, if the public key is in ``keyring``, the fingerprint
and the user ID.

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
policy deletes files. Omitted limits in either section use these defaults.

.. code-block:: ini

    [retention]

    hourly_copies  = 24
    daily_copies   = 7
    weekly_copies  = 4
    monthly_copies = 12
    yearly_copies  = 3


Local Retention Policy
~~~~~~~~~~~~~~~~~~~~~~

if ``keep_local_path`` is defined in `Backup Destination`_ the tool will apply ``[retention_local]`` on the local copies.

.. code-block:: ini

    [retention_local]

    hourly_copies  = 1
    daily_copies   = 1
    weekly_copies  = 0
    monthly_copies = 0
    yearly_copies  = 0

Running Intervals
~~~~~~~~~~~~~~~~~

By default **twindb-backup** will run `hourly`, `daily`, `weekly`, `monthly` and `yearly`.
If you would like to skip some runs ``[intervals]`` section is the right place to do so.

.. code-block:: ini

    [intervals]

    run_hourly  = yes
    run_daily   = yes
    run_weekly  = yes
    run_monthly = yes
    run_yearly  = yes

See `Weekly and monthly S3 file copies`_ before scheduling explicit jobs
alongside daily S3 file backups.

Monitoring
~~~~~~~~~~

**TwinDB Backup** currently supports two ways to monitor backups. For a simple
case you can use emails notifications. The tool doesn't produce any output if a run
was successful and will log any errors to standard error output.

For comprehensive monitoring **TwinDB Backup** exports backup and restore metrics to Datadog_.

Email notification
------------------

The backup jobs run from the cron configuration ``/etc/cron.d/twindb-backup``, installed as :ref:`installation` describes.
If a backup job fails, cron sends its standard error output to the email address in ``MAILTO``.
Define it in the same file.

.. code-block:: console

    MAILTO = alerts@yourdomain.com
    PATH=/usr/local/bin:/usr/bin:/bin
    @hourly  root twindb-backup backup hourly
    @daily   root twindb-backup backup daily
    @weekly  root twindb-backup backup weekly
    @monthly root twindb-backup backup monthly
    @yearly  root twindb-backup backup yearly


Datadog integration
-------------------

To configure **TwinDB Backup** with Datadog you need to get ``api_key`` and
``app_key`` from Datadog. Check out https://app.datadoghq.com/account/settings#api for these.

When configured, **TwinDB Backup** will export two metrics to Datadog:

 * twindb.mysql.backup_time
 * twindb.mysql.restore_time

.. figure:: https://user-images.githubusercontent.com/1763754/56821474-426ad900-6803-11e9-8229-0aa47d8c51a4.png
    :width: 400px
    :align: center
    :height: 300px
    :alt: Backup time
    :figclass: align-center

.. figure:: https://user-images.githubusercontent.com/1763754/56821478-44cd3300-6803-11e9-91bf-ba5ab682769e.png
    :width: 400px
    :align: center
    :height: 300px
    :alt: Restore time
    :figclass: align-center


You can use those for building graphs and monitors.
Check out the `Monitoring MySQL Backups With Datadog and TwinDB Backup Tool`_
for more details [#]_.

.. code-block:: ini

    [export]

    transport = datadog
    api_key = 0269463bdd00317688ce40371b0774ab
    app_key = d925774d7ae7ba22538eaf89e659f157f89e659f1


.. _SSH keys authentication: https://access.redhat.com/documentation/en-US/Red_Hat_Enterprise_Linux/6/html/Deployment_Guide/s2-ssh-configuration-keypairs.html
.. _GPG: https://www.gnupg.org/
.. _Datadog: https://www.datadoghq.com/
.. _Monitoring MySQL Backups With Datadog and TwinDB Backup Tool: https://twindb.com/monitoring-mysql-backups/
.. _Recovery Point Objective: https://en.wikipedia.org/wiki/Disaster_recovery#Recovery_Point_Objective
.. [#] The keys are fake.
