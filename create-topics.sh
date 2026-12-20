#!/bin/sh
set -eu

prefix=${1:-}
case "$prefix" in
    ''|-*|*[!a-zA-Z0-9._-]*) echo "Использование: create-topics.sh <префикс>" >&2; exit 2 ;;
esac

topics() {
    kafka-topics.sh --bootstrap-server "$BS" "$@"
}

create() {
    topics --create --topic "$1" --partitions 6 --replication-factor 3 \
        --config min.insync.replicas=2 --config "$2"
}

escaped=$(printf '%s' "$prefix" | sed 's/[.]/[.]/g')
pattern="^(transfers|${escaped}[.](ledger|balances|duplicates))$"
topics --delete --if-exists --topic "$pattern"
for attempt in $(seq 1 30); do
    existing=$(topics --list)
    if ! printf '%s\n' "$existing" | grep -Eq "$pattern"; then
        create transfers retention.ms=-1
        create "$prefix.ledger" retention.ms=-1
        create "$prefix.balances" cleanup.policy=compact
        create "$prefix.duplicates" retention.ms=-1
        exit 0
    fi
    sleep 1
done
echo "Не удалось дождаться удаления топиков" >&2
exit 1
