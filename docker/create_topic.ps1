param(
    [string]$ContainerName = "nyc-taxi-kafka",
    [string]$TopicName = "taxi-trips",
    [int]$Partitions = 3,
    [int]$ReplicationFactor = 1
)

$ErrorActionPreference = "Stop"

Write-Host "Creating Kafka topic '$TopicName' ($Partitions partitions, replication factor $ReplicationFactor)..."

docker exec $ContainerName kafka-topics `
    --create `
    --if-not-exists `
    --topic $TopicName `
    --bootstrap-server localhost:9092 `
    --partitions $Partitions `
    --replication-factor $ReplicationFactor

if ($LASTEXITCODE -ne 0) {
    throw "Failed to create topic '$TopicName'."
}

Write-Host "Describing topic '$TopicName':"
docker exec $ContainerName kafka-topics `
    --describe `
    --topic $TopicName `
    --bootstrap-server localhost:9092
