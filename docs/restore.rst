.. _restore:

=====================
Restore from a backup
=====================

This page starts with the common case: files are gone, and you need them back. MySQL comes after that.

The examples restore the machine ``db1`` from the S3 bucket ``example-backups``. The tool reads
``/etc/twindb/twindb-backup.cfg``, as it does for a backup. Run the commands as root, in one terminal, and start with
this:

.. code-block:: console

    umask 077

A copy has files that other users of the machine must not read. With this ``umask``, the directories and files that you
make are closed to them. The restored files keep the mode that they had in the backup, but nobody else can reach them
until you move them to their place.

**The** ``umask`` **changes nothing for a directory or a file that exists already.** So download and restore to names
that don't exist yet, in a directory where only root can write. The examples use ``/srv``. ``/tmp`` isn't such a
directory. If a command says that a directory exists, take another name.

Restore a copy now and then, before you need one. It is the only proof that your backups work, and that you still have
the secret key.

.. _restore-files:

I need my files back
~~~~~~~~~~~~~~~~~~~~

**1. Find the copy.** List the copies of files:

.. code-block:: console

    twindb-backup ls --type files

The tool prints the local copies first, if it keeps any, and then the ones on the destination. They look like this:

.. code-block:: text

    s3://example-backups/db1/daily/files/_srv_example-2026-12-30_00_00_02.tar.gz
    s3://example-backups/db1/daily/files/_srv_example-2026-12-31_00_00_02.tar.gz
    s3://example-backups/db1/weekly/files/_srv_example-2026-12-27_00_00_02.tar.gz

The name says which machine the copy is from, its interval, the directory, with ``_`` for each ``/``, and when the
backup started, in the machine's time.

**2. Restore it in a new directory.** The tool makes it. Choose a file system with enough space for the whole copy: the
tool can't restore a part of it. The tool refuses a directory that has something in it. It takes an empty one, but
doesn't close it to other users.

.. code-block:: console

    twindb-backup restore file \
        s3://example-backups/db1/daily/files/_srv_example-2026-12-31_00_00_02.tar.gz \
        --dst /srv/restored
    echo $?

**3. Check the exit code**, which ``echo $?`` prints. ``0`` means that the whole copy is there. With another code, the
last line of the restore has the reason, and the directory may have only some of the files, so don't use them. Try again
with another directory that is new. Delete the first one only if this restore made it: if the tool refused it because it
isn't empty, what is in it was there before.

**4. Move the files to their place.** Each file has its whole path under the directory: ``/srv/example/data`` is in
``/srv/restored/srv/example/data``. Files have the owner, the mode and the time that they had in the backup. Look at
them:

.. code-block:: console

    ls -l /srv/restored/srv/example/data

If ``/srv/example/data`` is gone, move the restored one in:

.. code-block:: console

    test ! -e /srv/example/data &&
        mv -T /srv/restored/srv/example/data /srv/example/data
    echo $?

If something of it is left, move that away first, to a name that nothing has yet:

.. code-block:: console

    test ! -e /srv/example/data.old &&
        mv -T /srv/example/data /srv/example/data.old &&
        mv -T /srv/restored/srv/example/data /srv/example/data
    echo $?

``0`` means that the restored files are in their place. The commands stop at the first one that fails. If the code is
another one and there is no message, the name after ``test ! -e`` exists. If ``/srv/example/data`` is a mount point,
move what is in it, not the directory itself, as in step 4 of :ref:`restore-mysql`.

If you have to make a directory for them first, open it with ``chmod`` for the users who need it: the ``umask`` closes
it. Delete ``/srv/restored`` and ``/srv/example/data.old`` when you are sure that you don't need them.

.. _restore-encrypted:

The copy is encrypted
~~~~~~~~~~~~~~~~~~~~~

The name of an encrypted copy ends with ``.gpg``. To restore it you need:

* ``gpg`` and ``gpg-agent``. On Ubuntu each is a package of its own, and ``gpg`` installs both;
* the ``[gpg]`` section in the configuration, as for the backup, and in its ``keyring`` the public key that the copy is
  encrypted to;
* the secret key.

The secret key shouldn't be on the machine, so bring it there for the restore only. Make a directory for it that only
root can read. On Ubuntu ``/run`` is in memory, and it isn't in the backup unless ``backup_dirs`` has it:

.. code-block:: console

    mkdir -m 700 /run/restore-gnupg

If ``mkdir`` says that the directory exists, leave that one alone, and take another name here and below. Then copy the
secret key into the directory. Here it is in the file ``secret.asc`` on the machine where you keep it, and you run this
there:

.. code-block:: console

    scp secret.asc root@db1.example.com:/run/restore-gnupg/

Back on the machine with the tool, import it. ``GNUPGHOME`` makes ``gpg`` keep it in the same directory:

.. code-block:: console

    export GNUPGHOME=/run/restore-gnupg
    gpg --import /run/restore-gnupg/secret.asc

If the key has a passphrase, this lets ``gpg`` ask for it in your terminal:

.. code-block:: console

    export GPG_TTY=$(tty)

Then restore the copy in the same terminal, as above:

.. code-block:: console

    twindb-backup restore file \
        s3://example-backups/db1/daily/files/_srv_example-2026-12-31_00_00_02.tar.gz.gpg \
        --dst /srv/restored
    echo $?

If a key isn't there, the last line of the restore says which one: it has the ID of the key that the copy is encrypted
to. **Afterwards, also if the restore failed, delete the directory.** Both ``secret.asc`` and the imported key are in
it:

.. code-block:: console

    gpgconf --kill gpg-agent
    unset GNUPGHOME
    rm -r /run/restore-gnupg

With the ``[gpg]`` section, the tool decrypts every copy. So for a copy from before you turned the encryption on, whose
name doesn't end with ``.gpg``, use a configuration without that section: make a copy of the file without it, and name
it with ``--config``.

.. _restore-glacier:

The copy is in Glacier
~~~~~~~~~~~~~~~~~~~~~~

S3 can't read an object in the storage classes Glacier Flexible Retrieval and Deep Archive until you request it. The
restore of such a copy fails, and its last line ends like this:

.. code-block:: text

    s3://example-backups/db1/monthly/files/_srv_example-2026-12-01_00_00_02.tar.gz is archived. Request a Glacier restore, wait for completion and retry.

The tool doesn't request it. Do it in the S3 console, or with the AWS CLI and an access key that has the permission
``s3:RestoreObject``. This asks S3 to make the object readable for seven days:

.. code-block:: console

    aws s3api restore-object --bucket example-backups \
        --key db1/monthly/files/_srv_example-2026-12-01_00_00_02.tar.gz \
        --restore-request '{"Days": 7, "GlacierJobParameters": {"Tier": "Standard"}}'

S3 needs hours for that, for Deep Archive up to 12 with the tier ``Standard`` and up to 48 with the cheaper ``Bulk``.
`AWS describes the tiers
<https://docs.aws.amazon.com/AmazonS3/latest/userguide/restoring-objects-retrieval-options.html>`_. Ask how far it is:

.. code-block:: console

    aws s3api head-object --bucket example-backups \
        --key db1/monthly/files/_srv_example-2026-12-01_00_00_02.tar.gz \
        --query Restore --output text

When the answer has ``ongoing-request="false"``, run the same ``twindb-backup restore`` again, before the seven days are
over. An incremental MySQL copy needs its full copy too, so request both.

.. _restore-elsewhere:

On another machine
~~~~~~~~~~~~~~~~~~

The machine is gone, or you want to try a restore somewhere else. :ref:`Install the tool <installation>` on the other
machine.

.. warning::

    The package also installs the cron jobs. If the new machine has the same name as the old one, its backups count
    together with the old ones, and the retention deletes the oldest. Until you have your files, move
    ``/etc/cron.d/twindb-backup`` away.

A restore needs only the destination and its settings, and ``[gpg]`` if the copy is encrypted. Write them to a file of
their own, ``/etc/twindb/restore.cfg``, which only root can read:

.. code-block:: ini

    [destination]
    backup_destination = s3

    [s3]
    AWS_ACCESS_KEY_ID = XXXXX
    AWS_SECRET_ACCESS_KEY = YYYYY
    AWS_DEFAULT_REGION = us-east-1
    BUCKET = example-backups

    [gpg]
    keyring = /run/restore-gnupg/pubring.kbx
    recipient = backup@example.com

For an encrypted copy, bring the secret key as :ref:`restore-encrypted` describes, to ``/run/restore-gnupg``. The file
with the secret key also has the public one, so the import makes the ``keyring`` above.

The tool lists the copies of every machine that stores them in the bucket. Find the one that you need, and go on from
step 2 above:

.. code-block:: console

    twindb-backup --config /etc/twindb/restore.cfg ls --type files
    twindb-backup --config /etc/twindb/restore.cfg restore file \
        s3://example-backups/db1/daily/files/_srv_example-2026-12-31_00_00_02.tar.gz.gpg \
        --dst /srv/restored
    echo $?

In the end, delete the directory with the secret key, and ``/etc/twindb/restore.cfg``, which has the access key.

.. _restore-by-hand:

Without the tool
~~~~~~~~~~~~~~~~

A copy of files is a compressed ``tar`` archive, and an encrypted one is encrypted with ``gpg``. So you can restore it
with these programs alone. **In this version you have to do that for**:

* copies on Azure, Google Cloud Storage or an SSH server. ``twindb-backup ls`` lists them, but a restore from there
  fails;
* copies of files that ``bzip2`` or ``lbzip2`` compressed. Their names end with ``.tar.bz`` or ``.tar.bz.gpg``.

If the machine still has the copy in ``keep_local_path``, take it from there: the tool restores that one, unless
``bzip2`` or ``lbzip2`` compressed it.

Download the copy first. From an SSH server, for example:

.. code-block:: console

    scp twindb@backup.example.com:/srv/backups/db1/daily/files/_srv_example-2026-12-31_00_00_02.tar.gz /srv/

On Azure, a copy is one blob. **On Google Cloud Storage, a copy is one or more objects.** Their names are the one that
``ls`` prints, and then ``/part-0000000000000000``, ``/part-0000000000000001`` and so on. Download all of them in a
new directory, and join them in this order:

.. code-block:: console

    mkdir /srv/parts
    gcloud storage cp \
        "gs://example-backups/db1/daily/files/_srv_example-2026-12-31_00_00_02.tar.gz/part-*" \
        /srv/parts/
    cat /srv/parts/part-* > /srv/_srv_example-2026-12-31_00_00_02.tar.gz

For an encrypted copy, bring the secret key first, and delete it afterwards, as :ref:`restore-encrypted` describes.

Extract the copy in a new directory. Take the line for its name:

.. code-block:: console

    mkdir /srv/restored
    # .tar.gz
    tar -xzf /srv/_srv_example-2026-12-31_00_00_02.tar.gz -C /srv/restored
    # .tar.bz
    tar -xjf /srv/_srv_example-2026-12-31_00_00_02.tar.bz -C /srv/restored
    # .tar.gz.gpg
    gpg --decrypt /srv/_srv_example-2026-12-31_00_00_02.tar.gz.gpg | tar -xz -C /srv/restored
    # .tar.bz.gpg
    gpg --decrypt /srv/_srv_example-2026-12-31_00_00_02.tar.bz.gpg | tar -xj -C /srv/restored

If ``gpg`` or ``tar`` prints an error, the files aren't complete. Otherwise go on from step 4 above.

.. _restore-mysql:

Restore MySQL
~~~~~~~~~~~~~

The restore makes a data directory that a MySQL server can start with. It doesn't touch the server that runs. The
machine needs the XtraBackup programs, as for a backup, and the configuration needs a ``[mysql]`` section, also if no
server runs there. The section can be as short as this:

.. code-block:: ini

    [mysql]
    full_backup = daily

**1. Find the copy.** ``ls`` lists the copies, and ``status`` says for each one whether it is full or incremental:

.. code-block:: console

    twindb-backup ls --type mysql
    twindb-backup status

Don't show the output of ``status`` to others: it can have :ref:`passwords from my.cnf <status-passwords>`.

**2. Restore it in a new directory.** For an incremental copy, the tool also takes a full one. It prepares the data.
Keep the output in a file:

.. code-block:: console

    twindb-backup restore mysql \
        s3://example-backups/db1/hourly/mysql/mysql-2026-12-31_10_00_02.xbstream.gz \
        --dst /srv/mysql-restored > /root/restore.log 2>&1
    echo $?
    grep -c "completed OK!" /root/restore.log
    grep ERROR /root/restore.log

**3. Check the result before you touch the data of a server.** The restore is good only if all of this is true:

* ``echo $?`` prints ``0``;
* ``grep -c`` prints ``1`` for a full copy, or ``3`` for an incremental one. XtraBackup says ``completed OK!`` each time
  that it has prepared the data, and an incremental copy takes three times;
* ``grep ERROR`` prints nothing.

The exit code alone isn't enough: in this version the tool also exits with 0, and says ``Successfully restored``, when a
program that it ran has failed. The data directory isn't complete then. Two kinds of copies fail like that:

* incremental copies of MariaDB;
* an incremental copy that the tool puts on the wrong full copy. It doesn't look at the ``parent`` that ``status``
  prints. It takes the newest full copy of the same interval, or if there is none, of the next longer interval that has
  one. With a full copy every day, that is right for the hourly copies since the last daily one, also when there is a
  newer weekly one. It is wrong for yesterday's hourly copies. ``twindb-backup --debug restore mysql`` prints which one
  it takes, after ``Full parent copy is``.

:ref:`restore-mysql-by-hand` helps with both. For other errors, ``/root/restore.log`` has the reason.

**4. Put the data directory in place.** Here the service is ``mysql``, and its data directory is ``/var/lib/mysql``. On
some systems the service is ``mysqld`` or ``mariadb``. Take the names of your server in all commands of this step.

The restore also wrote the server's ``my.cnf`` files, in ``_config``. They don't belong in the data directory, so move
them away. Compare them with the configuration of the server if you restore on another machine:

.. code-block:: console

    mv -T /srv/mysql-restored/_config /srv/mysql-config

Then find out where the data directory is, and if it is a mount point:

.. code-block:: console

    readlink -f /var/lib/mysql
    mountpoint /var/lib/mysql

If ``readlink`` prints another directory, ``/var/lib/mysql`` is a symbolic link. Take the directory that it prints in
all commands below, in place of ``/var/lib/mysql``.

**If it isn't one,** stop the server, keep its old data directory, and copy the new one in. The ``&&`` matter: when a
command fails, the next ones don't run:

.. code-block:: console

    systemctl stop mysql &&
        mv -T /var/lib/mysql /var/lib/mysql.old &&
        mkdir -m 750 /var/lib/mysql &&
        cp -R /srv/mysql-restored/* /var/lib/mysql/ &&
        chown -R mysql:mysql /var/lib/mysql &&
        systemctl start mysql

**If it is one,** you can't move the directory itself. Move what is in it to a directory that has enough space.
``lost+found`` belongs to the file system, so it stays as it is:

.. code-block:: console

    systemctl stop mysql &&
        mkdir /srv/mysql.old &&
        find /var/lib/mysql/ -mindepth 1 -maxdepth 1 ! -name lost+found -exec mv -t /srv/mysql.old {} + &&
        cp -R /srv/mysql-restored/* /var/lib/mysql/ &&
        find /var/lib/mysql/ -mindepth 1 -maxdepth 1 ! -name lost+found -exec chown -R mysql:mysql {} + &&
        chown mysql:mysql /var/lib/mysql &&
        systemctl start mysql

If a command fails, the old data is still where it was, or in ``mysql.old``. Find the reason before you go on. Delete
``mysql.old`` and ``/srv/mysql-restored`` when the server works and you are sure that its data is right.

An encrypted copy, one in Glacier, and a restore on another machine need the same steps as for files.

.. _restore-binlogs:

Go forward with the binary logs
-------------------------------

The copy has the data from the moment of the backup. The binary logs have what changed after it. The tool copies them,
but doesn't apply them. Download them:

.. code-block:: console

    aws s3 cp --recursive s3://example-backups/db1/binlog/ /srv/binlog/

If their names end with ``.gpg``, decrypt them. This needs the secret key, as :ref:`restore-encrypted` describes:

.. code-block:: console

    gpg --decrypt-files /srv/binlog/*.gpg

Unpack them. If the names have ``.bz``, use ``bunzip2`` and ``*.bz``:

.. code-block:: console

    gunzip /srv/binlog/*.gz

``xtrabackup_binlog_info`` in the restored directory says where to start:

.. code-block:: console

    cat /srv/mysql-restored/xtrabackup_binlog_info

.. code-block:: text

    binlog.000008	157

Apply that file from that position, and every later one, in one command. The server has to run with the restored data:

.. code-block:: console

    cd /srv/binlog
    mysqlbinlog --start-position=157 binlog.000008 binlog.000009 binlog.000010 | mysql

To stop before a mistake, such as a ``DROP TABLE``, add ``--stop-datetime="2026-12-31 10:42:00"``.

.. _restore-mysql-by-hand:

MySQL by hand
-------------

The tool can't restore the two kinds of copies in step 3, nor any copy on Azure, Google Cloud Storage or an SSH server.
The programs of XtraBackup can. Download the copy, as :ref:`restore-by-hand` describes, and unpack it in a new
directory. Take the line for the name of your copy:

.. code-block:: console

    mkdir /srv/full
    # .xbstream.gz
    gunzip -c /srv/mysql-2026-12-30_00_00_02.xbstream.gz | xbstream -x -C /srv/full
    # .xbstream.gz.gpg
    gpg --decrypt /srv/mysql-2026-12-30_00_00_02.xbstream.gz.gpg | gunzip | xbstream -x -C /srv/full

For a name with ``.bz``, use ``bunzip2`` in place of ``gunzip``. **A full copy** then needs only this:

.. code-block:: console

    xtrabackup --prepare --target-dir=/srv/full

**An incremental copy** is based on one full copy, which ``twindb-backup status`` calls its ``parent``. Unpack that full
copy as above, but don't prepare it yet. Unpack the incremental one in a directory of its own. Then apply it to the full
one:

.. code-block:: console

    mkdir /srv/incremental
    gunzip -c /srv/mysql-2026-12-30_10_00_02.xbstream.gz | xbstream -x -C /srv/incremental
    xtrabackup --prepare --apply-log-only --target-dir=/srv/full
    xtrabackup --prepare --target-dir=/srv/full --incremental-dir=/srv/incremental

**With MariaDB**, unpack the copies with ``mbstream`` in place of ``xbstream``, and prepare them with ``mariabackup``.
It has no ``--apply-log-only``:

.. code-block:: console

    mariabackup --prepare --target-dir=/srv/full
    mariabackup --prepare --target-dir=/srv/full --incremental-dir=/srv/incremental

Each of these programs has to end with ``completed OK!``. Then ``/srv/full`` is the data directory. Go on from step 4
above with it. It has no ``_config``.

.. _verify:

Verify a MySQL backup
~~~~~~~~~~~~~~~~~~~~~

``verify mysql`` restores a copy in a temporary directory, deletes it, and prints which copy it was and how long that
took. Run it on the machine that the copy is from:

.. code-block:: console

    twindb-backup verify mysql latest > /root/verify.log 2>&1
    tail -n 5 /root/verify.log
    grep -c "completed OK!" /root/verify.log
    grep ERROR /root/verify.log

.. code-block:: text

    {
        "backup_copy": "db1/daily/mysql/mysql-2026-12-31_00_00_02.xbstream.gz",
        "restore_time": 5.9,
        "success": true
    }

The copy is good only if all of this is true:

* ``backup_copy`` is the copy that you mean, of the machine that you mean, also with ``latest``;
* ``success`` is ``true``;
* ``grep -c`` prints ``1`` for a full copy or ``3`` for an incremental one, and ``grep ERROR`` prints nothing, as
  :ref:`for a restore <restore-mysql>`.

The exit code says nothing: it is 0 also when ``success`` is ``false``. And in this version ``success`` is ``true`` also
when a program that the tool ran has failed.

**Don't use it for the copies of another machine.** It looks for them in the status of the machine where it runs, also
with ``--hostname``. So it says ``false`` there, or it verifies a copy of the wrong machine and says ``true``. Do a
restore instead.

There is no such command for files. Restore a copy of them to check it.

See what is there
~~~~~~~~~~~~~~~~~

``ls`` lists all copies, or those of one type: ``files``, ``mysql`` or ``binlog``.

.. code-block:: console

    twindb-backup ls
    twindb-backup ls --type binlog

``status`` has more about the MySQL copies and the binary logs of one machine, as JSON:

.. code-block:: console

    twindb-backup status
    twindb-backup status --hostname db1
    twindb-backup status --type binlog

For each MySQL copy it has the ``type``, ``full`` or ``incremental``, the ``parent`` of an incremental one, and when the
backup started and finished, in seconds since 1970. There is no status of files: use ``ls --type files``.

.. _status-passwords:

**The status of MySQL can have passwords.** It has the content of the server's ``my.cnf`` files, only encoded with
base64. Don't paste it in a public place, for example in a bug report. The same is true for the output of any command
with ``--debug``.
