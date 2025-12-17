# Rule-Based Custom Kafka Partitioner Demo

This project demonstrates a custom Kafka partitioner that routes messages based on rules: `USA` keys go to the last partition, others are hashed across the remaining partitions.

## Prerequisites

- **Java 21** (LTS version)
- **Maven** (for building)
- **Docker** (for running Kafka)

## Installation and Setup

1. **Clone the repository**:
   ```bash
   git clone <your-repo-url>
   cd Rule-BasedCustomKafkaPartitioner
   ```

2. **Install JDK 21** (if not already installed):
   - On macOS: `brew install --cask temurin21`
   - Or download from [Adoptium](https://adoptium.net/)

3. **Install Maven** (if not already installed):
   - On macOS: `brew install maven`

4. **Verify installations**:
   ```bash
   java -version  # Should show Java 21
   mvn -v
   docker --version
   ```

## Running the Application

### 1. Start Kafka with Docker

The project includes a `docker-compose.yml` for a single-node Kafka setup.

```bash
# Start Kafka broker (in background)
docker-compose up -d

# Wait ~10-15 seconds for Kafka to be ready
```

### 2. Build the Project

```bash
# Build and compile
mvn clean package -q

# Copy runtime dependencies
mvn dependency:copy-dependencies -DoutputDirectory=target/dependency -q
```

### 3. Run the Producer

The producer sends sample messages with keys `INDIA`, `GERMANY`, `USA`, `FRANCE`, `USA` to topic `orders`.

```bash
# Run with dependencies on classpath
java -cp 'target/classes:target/dependency/*' com.example.kafka.KafkaProducerDemo
```

**Expected Producer Output**:
```
SLF4J: Failed to load class "org.slf4j.impl.StaticLoggerBinder".
SLF4J: Defaulting to no-operation (NOP) logger implementation
SLF4J: See http://www.slf4j.org/codes.html#StaticLoggerBinder for further details.
Sent key=INDIA value=Order-1 → partition=1
Sent key=GERMANY value=Order-2 → partition=1
Sent key=FRANCE value=Order-4 → partition=2
Sent key=USA value=Order-3 → partition=3
Sent key=USA value=Order-5 → partition=3
```

- `USA` messages go to partition 3 (last partition).
- Other keys are hashed to partitions 0-2.

### 4. Run the Consumer (in another terminal)

To verify messages and partitions (running inside Docker container):

```bash
# Consume from topic 'orders' and print key + partition
docker exec -it kafka /usr/bin/kafka-console-consumer --bootstrap-server localhost:9092 --topic orders --from-beginning --property print.key=true --property print.partition=true
```

**Expected Consumer Output** (after producer runs):
```
INDIA	Order-1	partition=1
GERMANY	Order-2	partition=1
FRANCE	Order-4	partition=2
USA	Order-3	partition=3
USA	Order-5	partition=3
```

## Output Directory

- **Build outputs**: `target/classes/` (compiled classes)
- **Dependencies**: `target/dependency/` (copied JARs)
- **Logs**: Check terminal output for producer/consumer logs; no separate log files by default.

## Stopping Kafka

```bash
docker-compose down
```

## Notes

- The SLF4J warning is harmless (add `slf4j-simple` dependency to `pom.xml` to suppress).
- Ensure Kafka is running before running producer/consumer.
- Topic `orders` is auto-created with 4 partitions by default.
- Custom partitioner logic: `USA` → last partition; others → hash % (numPartitions - 1).
https://www.notion.so/Custom-partition-2ccd0fdb852b80dd82f4eba7febc5ae1
## Troubleshooting

- **ClassNotFoundException**: Ensure classpath includes `target/classes` and `target/dependency/*`.
- **TimeoutException**: Kafka broker not reachable; check `docker-compose ps` and wait for startup.
- **Partition mismatch**: Verify topic has >1 partition; recreate topic if needed.</content>
<filePath>/Users/aniketsaxena/Documents/p/p0/educative/kafka/Rule-BasedCustomKafkaPartitioner/README.md