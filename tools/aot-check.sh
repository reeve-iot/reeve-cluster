#!/usr/bin/env bash

set -euo pipefail

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
consumer="$root/tests/Reeve.Cluster.AotConsumer"
unguarded="$root/tests/Reeve.Cluster.AotConsumer.Unguarded"
rid=${AOT_CHECK_RID:-linux-x64}
work=$(mktemp -d)
container="reeve-aot-check-$$"
password=$(od -An -N12 -tx1 /dev/urandom | tr -d ' \n')

cleanup() {
  docker rm -f "$container" >/dev/null 2>&1 || true
  rm -rf "$work"
}
trap cleanup EXIT

fail() { echo "aot-check: $*" >&2; exit 1; }

clean_consumer() { rm -rf "$consumer/obj" "$consumer/bin" "$unguarded/obj" "$unguarded/bin"; }

echo "aot-check: starting postgres:18"
docker run -d --name "$container" -e POSTGRES_PASSWORD="$password" -p 127.0.0.1::5432 postgres:18 >/dev/null
port=$(docker port "$container" 5432/tcp | head -1 | sed 's/.*://')
for _ in $(seq 1 60); do
  docker exec "$container" pg_isready -h 127.0.0.1 -U postgres >/dev/null 2>&1 && break
  sleep 1
done
docker exec "$container" pg_isready -h 127.0.0.1 -U postgres >/dev/null || fail "postgres did not become ready"

echo "aot-check: publishing the consumer with NativeAOT"
clean_consumer
dotnet publish "$consumer" -c Release -r "$rid" -o "$work/out" >"$work/publish.log" 2>&1 \
  || { tail -50 "$work/publish.log" >&2; fail "publishing the consumer failed (log above)"; }

grep -E 'warning IL[0-9]+' "$work/publish.log" | sed -E 's/ \[[^]]*\]$//' | sort -u >"$work/warnings.txt" || true
grep -P 'warning IL[0-9]+: Reeve\.Cluster\.(?!AotConsumer)|/src/Reeve\.Cluster[^/]*/' "$work/warnings.txt" >"$work/ours.txt" || true
if [[ -s $work/ours.txt ]]; then
  cat "$work/ours.txt" >&2
  fail "the Reeve.Cluster packages raised the trim or AOT warnings above"
fi
echo "aot-check: no trim or AOT warning from the Reeve.Cluster packages ($(wc -l <"$work/warnings.txt") from EF Core, Npgsql and the consumer itself)"

echo "aot-check: running the consumer"
REEVE_AOT_DATABASE="Host=127.0.0.1;Port=$port;Database=postgres;Username=postgres;Password=$password" "$work/out/Reeve.Cluster.AotConsumer" \
  || fail "the consumer's checks failed"

echo "aot-check: publishing a consumer with an unmarked bulk update, which must be refused"
clean_consumer
if AotConsumerUnmarkedBulk=true dotnet publish "$consumer" -c Release -r "$rid" -o "$work/out-unmarked" >"$work/unmarked.log" 2>&1; then
  clean_consumer
  fail "the unmarked bulk update was precompiled; the bulk guard did not refuse it"
fi
clean_consumer
grep -q 'is not captured' "$work/unmarked.log" \
  || { tail -50 "$work/unmarked.log" >&2; fail "publishing the unmarked consumer failed, but not with the bulk guard's refusal (log above)"; }

echo "aot-check: passed"
