#!/usr/bin/env bash
# Run from a checkout with the Kafka writer and a separate read-only MySQL option file.
set -euo pipefail
cd "$(dirname "$0")/.."
umask 077

: "${HELIOS_CNF:?Set HELIOS_CNF to the absolute path of your private MySQL client option file}"
[[ -r "$HELIOS_CNF" && -r client.properties ]] || { echo "Check HELIOS_CNF and client.properties" >&2; exit 1; }
db=(mysql --defaults-extra-file="$HELIOS_CNF" --batch --raw --skip-column-names --connect-timeout=10)
jar=target/ccloud-java-client-1.0.0.jar
stem=data/fixture-v1
out=evidence/fixture-001
mkdir -p "$out"

if [[ -e "$out/full.json" && ! -f "$out/initial.ok" ]] ||
   [[ -e "$out/timeouts.json" && ! -f "$out/full.ok" ]]; then
    echo "Incomplete prior evidence. Inspect $out before continuing." >&2
    exit 1
fi

# Check database access, cursor support and the clean baseline before the first send.
if [[ ! -e "$out/initial.json" ]]; then
    "${db[@]}" < sql/04_fixture_snapshot.sql > "$out/before.tsv"
    grep -q $'^cursor\t' "$out/before.tsv" || { echo "No Pipeline cursors visible." >&2; exit 1; }
    if grep -qv $'^cursor\t' "$out/before.tsv"; then
        echo "fixture-001 already has rows. Use its original evidence or a fresh run ID." >&2
        exit 1
    fi
fi

mvn -q -DskipTests package
previous=
for mode in initial full timeouts; do
    attempt="$out/$mode"
    if [[ -f "$attempt.ok" && ( ! -s "$attempt.json" || ! -s "$attempt.tsv" ) ]]; then
        echo "Missing evidence for $mode. Check $out before continuing." >&2
        exit 1
    fi
    if [[ ! -e "$attempt.json" ]]; then
        state=$("${db[@]}" -e "SELECT STATE FROM information_schema.PIPELINES
            WHERE DATABASE_NAME='rtb_demo' AND PIPELINE_NAME='kafka_bid_request_results_v1'")
        [[ "$state" == Running ]] || { echo "Check the Pipeline state (expected Running)." >&2; exit 1; }
        echo "Publishing $mode"
        java -jar "$jar" fixture send "$stem" "$mode" "$attempt"
    fi

    # Keep verified snapshots immutable. A rerun resumes from the existing receipts.
    check=(java -jar "$jar" fixture check "$stem" "$mode" "$attempt")
    if [[ -n "$previous" ]]; then check+=("$previous"); fi
    if [[ -f "$attempt.ok" ]]; then
        "${check[@]}"
    else
        deadline=$((SECONDS + 90))
        while true; do
            "${db[@]}" < sql/04_fixture_snapshot.sql > "$attempt.tsv.tmp"
            mv "$attempt.tsv.tmp" "$attempt.tsv"
            if "${check[@]}" > "$attempt.log" 2>&1; then
                cat "$attempt.log"
                break
            fi
            if (( SECONDS >= deadline )) || ! grep -q 'Pipeline has not passed' "$attempt.log"; then
                cat "$attempt.log" >&2
                exit 1
            fi
            sleep 2
        done
        "${db[@]}" < sql/05_fixture_counts.sql | tee "$attempt.counts.tsv"
        awk -F '\t' 'NR == 1 { ok = ($1 == 100 && $2 == 100 && $3 == 10 && $4 == 10) }
            NR > 1 {
                hotspot = ($1 == 101 && $2 == "us-east-1" && $3 == "2.4.1")
                if ($4 != 25 || $5 != (hotspot ? 7 : 1) || $6 != (hotspot ? 28 : 4)) ok = 0
                hits += hotspot
            }
            END { exit !(ok && NR == 5 && hits == 1) }' "$attempt.counts.tsv" || {
            echo "SQL totals or cohort count did not match the fixture." >&2
            exit 1
        }
        touch "$attempt.ok"
    fi
    previous="$attempt"
done
echo "Step 12 passed. Evidence saved in $out"
