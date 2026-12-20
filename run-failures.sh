#!/bin/bash
set -euo pipefail

case "${1:-}" in
    eos|alos) prefix=$1 ;;
    *) echo "Использование: $0 eos|alos" >&2; exit 2 ;;
esac
out=results/$prefix
mkdir -p "$out"
instance=$(docker compose --profile streams ps --format "{{.Name}}" streams | sort | head -1)
test -n "$instance"

event() {
    echo "$(date -u +%FT%TZ) $*" | tee -a "$out/events.txt"
}

group() {
    docker compose run --rm -T tools -c \
        "kafka-consumer-groups.sh --bootstrap-server \$BS --describe --group transfers-$prefix"
}

: > "$out/events.txt"
event docker compose run --rm -T tools generate.sh
docker compose run --rm -T tools generate.sh > "$out/generator.log" 2>&1 &
generator=$!
for round in 1 2; do
    sleep 42
    group > "$out/before-$round.txt"
    kill -0 "$generator"
    event docker kill "$instance"
    docker kill "$instance"
    sleep 20
    event docker start "$instance"
    docker start "$instance"
done
wait "$generator"
event "Поставщик завершил работу"
for attempt in {1..30}; do
    group > "$out/lag.txt"
    if awk -v group="transfers-$prefix" '$1 == group {rows++; if ($6 != "0") bad++}
            END {exit !(rows == 12 && !bad)}' "$out/lag.txt"; then
        event "Отставание равно 0 во всех 12 партициях"
        break
    fi
    if [[ $attempt == 30 ]]; then exit 1; fi
    sleep 3
done
docker compose --profile streams logs --timestamps --no-color streams > "$out/streams.log"
docker compose run --rm -T tools -c \
    "kafka-topics.sh --bootstrap-server \$BS --describe --topic 'transfers-$prefix-.*'" > "$out/internal.txt"
docker compose run --rm -T --user "$(id -u):$(id -g)" tools check.sh "$prefix"
