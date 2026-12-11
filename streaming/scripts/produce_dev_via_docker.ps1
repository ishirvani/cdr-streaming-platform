# Produce DEV CDR lines into Kafka using kafka-console-producer inside the broker container.
$ErrorActionPreference = "Stop"
$Root = "C:\hadoop\cdr-member2-wt"
$Data = Join-Path $Root "ingestion\data\dev\cdr.jsonl.gz"
$Limit = if ($args.Count -ge 1) { [int]$args[0] } else { 500 }
$Topic = "telecom.cdr.dev.v1"
$Tmp = Join-Path $env:TEMP "cdr_dev_produce.jsonl"

Write-Host "DATA: $Data"
Write-Host "LIMIT: $Limit"

python -c @"
import gzip
from pathlib import Path
src = Path(r'$Data')
out = Path(r'$Tmp')
n = 0
limit = $Limit
with gzip.open(src, 'rt', encoding='utf-8') as f, out.open('w', encoding='utf-8', newline='\n') as w:
    for line in f:
        line = line.strip()
        if not line:
            continue
        w.write(line + '\n')
        n += 1
        if n >= limit:
            break
print('STAGED', n, '->', out)
"@

docker cp $Tmp "telecom-kafka:/tmp/cdr_dev_produce.jsonl"
docker exec telecom-kafka bash -lc "kafka-console-producer.sh --bootstrap-server localhost:9092 --topic $Topic < /tmp/cdr_dev_produce.jsonl"
docker exec telecom-kafka /opt/kafka/bin/kafka-run-class.sh kafka.tools.GetOffsetShell --broker-list localhost:9092 --topic $Topic --time -1
Write-Host "PRODUCE_DOCKER_OK"
