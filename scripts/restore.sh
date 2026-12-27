#!/bin/sh
set -eu

if [ "$#" -ne 1 ]; then
    echo "Usage: $0 YYYYMMDDTHHMMSSZ" >&2
    exit 2
fi
stamp=$1
case "$stamp" in
    [0-9][0-9][0-9][0-9][0-9][0-9][0-9][0-9]T[0-9][0-9][0-9][0-9][0-9][0-9]Z) ;;
    *) echo "Backup stamp must look like YYYYMMDDTHHMMSSZ" >&2; exit 2 ;;
esac

docker compose stop app
docker compose run --rm --no-deps \
    -e "BACKUP_STAMP=$stamp" \
    --entrypoint sh app -ec '
        database="/backups/threads-db-${BACKUP_STAMP}.sqlite"
        archive="/backups/threads-media-${BACKUP_STAMP}.tar.gz"
        test -s "$database"
        test -s "$archive"
        tar -tzf "$archive" >/dev/null
        rm -f /data/threads.db-wal /data/threads.db-shm
        cp "$database" /data/threads.db
        find /media -mindepth 1 -maxdepth 1 -exec rm -rf -- {} +
        tar --no-same-owner --no-same-permissions -xzf "$archive" -C /media
    '
docker compose up -d app
