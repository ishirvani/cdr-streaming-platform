#!/usr/bin/env bash
# Create every topic the ingestion layer needs, with an explicit partition count.
# Idempotent: existing topics are reported, not recreated.
# Exit status: 0 all topics present, 1 broker unreachable, 2 a topic could not be created.
set -Eeuo pipefail

BOOTSTRAP="${KAFKA_BOOTSTRAP_INTERNAL:-localhost:9092}"
CONTAINER="${KAFKA_CONTAINER:-telecom-kafka}"
PARTITIONS="${KAFKA_PARTITIONS:-6}"
RETENTION_MS="${KAFKA_RETENTION_MS:-604800000}"   # 7 days: the raw log must outlive a replay
K="sudo docker exec -i ${CONTAINER} /opt/kafka/bin"

log() { printf '%s %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*"; }
fail() { log "ERROR: $*"; exit "${2:-2}"; }

${K}/kafka-broker-api-versions.sh --bootstrap-server "${BOOTSTRAP}"  \
  || fail "broker not reachable at ${BOOTSTRAP} (is 'docker compose up -d' done and healthy?)" 1

create() {  # name partitions cleanup_policy extra_config...
  local name="$1" parts="$2" policy="$3"; shift 3
  local cfg=(--config "cleanup.policy=${policy}")
  if [[ "${policy}" == "delete" ]]; then cfg+=(--config "retention.ms=${RETENTION_MS}"); fi
  for extra in "$@"; do cfg+=(--config "${extra}"); done

  if ${K}/kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" --describe --topic "${name}" >/dev/null 2>&1; then
    local have
    have=$(${K}/kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" --describe --topic "${name}" \
           | awk -F'PartitionCount: ' 'NR==1{split($2,a," ");print a[1]}')
    log "exists  ${name} (partitions=${have})"
    [[ "${have}" == "${parts}" ]] || log "WARN ${name} has ${have} partitions, expected ${parts}; cell_id->partition mapping differs from config.PARTITIONS"
    return 0
  fi
  ${K}/kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" --create --topic "${name}" \
      --partitions "${parts}" --replication-factor 1 "${cfg[@]}" >/dev/null \
    || fail "could not create ${name}"
  log "created ${name} (partitions=${parts}, cleanup.policy=${policy})"
}

for ds in dev standard; do
  # Main streams: keyed by cell_id, retained for replay.
  create "telecom.cdr.${ds}.v1"       "${PARTITIONS}" delete "max.message.bytes=4194304"
  create "telecom.telemetry.${ds}.v1" "${PARTITIONS}" delete
  # Reference data: compacted, latest row per cell_id.
  create "telecom.inventory.${ds}.v1" 1 compact "min.cleanable.dirty.ratio=0.1"
  # Fixture: isolated topic, short retention, must never feed the main KPIs.
  create "telecom.fixture.${ds}.v1"   1 delete "retention.ms=86400000"
done

# Producer progress, written inside the same transaction as the data.
create "telecom.producer-checkpoints.v1" 1 compact

log "topic list:"
${K}/kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" --list | grep '^telecom\.' | sed 's/^/  /'
log "OK"
