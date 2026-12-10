#!/usr/bin/env bash

set -exu

wait_time=2
for _ in $(seq 5)
do
    apt-get -qq update && break
    echo "Waiting ${wait_time} seconds before retry"
    sleep ${wait_time}
    wait_time=$((wait_time * 2))
done

apt-get -qqq -y install apt-utils ca-certificates curl

bash /twindb-backup/support/bootstrap/install_twindb_backup.sh

rm -rf /var/lib/mysql
mkdir /var/lib/mysql

chmod 644 /etc/mysql/mysql.conf.d/mysqld.cnf
