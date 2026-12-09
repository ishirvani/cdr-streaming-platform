# Bootstrap local Kafka (Member 1 compose) for Member 2 STR-01/STR-06 evidence.
$ErrorActionPreference = "Stop"
$Root = Split-Path $PSScriptRoot -Parent | Split-Path -Parent
if (-not (Test-Path (Join-Path $Root "ingestion\docker-compose.yml"))) {
  $Root = "C:\hadoop\cdr-member2-wt"
}
$Compose = Join-Path $Root "ingestion\docker-compose.yml"
Write-Host "COMPOSE: $Compose"

Push-Location (Join-Path $Root "ingestion")
try {
  docker compose -f docker-compose.yml up -d
  Write-Host "Waiting for Kafka health..."
  $ok = $false
  for ($i = 0; $i -lt 40; $i++) {
    Start-Sleep -Seconds 3
    $status = docker inspect --format '{{.State.Health.Status}}' telecom-kafka 2>$null
    Write-Host "health=$status attempt=$i"
    if ($status -eq "healthy") { $ok = $true; break }
  }
  if (-not $ok) { throw "Kafka did not become healthy" }

  $topics = @(
    "telecom.cdr.dev.v1",
    "telecom.cdr.standard.v1",
    "telecom.fixture.dev.v1",
    "telecom.fixture.standard.v1",
    "telecom.telemetry.dev.v1",
    "telecom.telemetry.standard.v1",
    "telecom.inventory.dev.v1",
    "telecom.inventory.standard.v1",
    "telecom.producer-checkpoints.v1"
  )
  foreach ($t in $topics) {
    docker exec telecom-kafka /opt/kafka/bin/kafka-topics.sh `
      --bootstrap-server localhost:9092 `
      --create --if-not-exists `
      --topic $t --partitions 6 --replication-factor 1 | Out-Host
  }
  Write-Host "TOPIC_LIST:"
  docker exec telecom-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
  Write-Host "BOOTSTRAP_OK"
}
finally {
  Pop-Location
}
