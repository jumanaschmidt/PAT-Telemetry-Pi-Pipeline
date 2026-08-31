#!/usr/bin/env bash
# reset_db.sh : Wipe the telemetry database between test runs
# To Run: ./reset_db.sh [dbname]        (default: pat_main.db)
# NOTE: Deletes pat_main.db, pat_main.db-sh, & pat_main.db-wal

set -u

reset_db() {
    local db="${1:-pat_main.db}"

    if pgrep -x exec > /dev/null; then
        echo "refusing to delete: 'exec' is still running (pid $(pgrep -x exec | tr '\n' ' '))" >&2
        return 1
    fi

    local removed=0
    for f in "$db" "$db-wal" "$db-shm" "$db-journal"; do
        if [ -e "$f" ]; then
            rm -f "$f" && echo "removed $f"
            removed=1
        fi
    done

    [ "$removed" -eq 0 ] && echo "nothing to remove (no $db)"
    return 0
}

reset_db "$@"