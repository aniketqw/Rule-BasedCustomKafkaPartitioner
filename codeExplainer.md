# Custom Kafka Partitioner – Step-by-Step Explanation

## 📌 Purpose of This Code

This class defines a **custom Kafka producer partitioning strategy**.

It controls **which partition** a message is sent to based on the **message key**.

---

## 📦 Original Code

```java
package com.example.kafka;

import org.apache.kafka.clients.producer.Partitioner;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.InvalidRecordException;
import org.apache.kafka.common.utils.Utils;

import java.util.List;
import java.util.Map;

public class CustomPartitioner implements Partitioner {

    @Override
    public void configure(Map<String, ?> configs) {
    }

    @Override
    public int partition(String topic, Object key, byte[] keyBytes,
                         Object value, byte[] valueBytes,
                         Cluster cluster) {

        List<PartitionInfo> partitions = cluster.partitionsForTopic(topic);
        int numPartitions = partitions.size();

        if (keyBytes == null || !(key instanceof String)) {
            throw new InvalidRecordException("Message is missing the key");
        }

        // Force USA → last partition
        if (((String) key).equals("USA")) {
            return numPartitions - 1;
        }

        // Others → hash across remaining partitions
        return Math.abs(Utils.murmur2(keyBytes)) % (numPartitions - 1);
    }

    @Override
    public void close() {
    }
}
```

---

## 🧩 Class Declaration

```java
public class CustomPartitioner implements Partitioner
```

- This class **implements Kafka’s Partitioner interface**
- By doing so, it **must override**:
    - configure()
    - partition()
    - close()
- Kafka will call this class **at runtime** to decide partition assignment.

---

## ⚙️ configure()

## Method

```java
@Override
public void configure(Map<String, ?> configs) {
}
```

### What it does

- Allows Kafka to pass **configuration properties** to the partitioner
- Typically used for:
    - Reading custom configs
    - Initializing resources

### In this code

- The method is **empty**
- Meaning: **no custom configuration is required**

---

## 🧠 partition()

## Method (Core Logic)

```java
@Override
public int partition(String topic, Object key, byte[] keyBytes,
                     Object value, byte[] valueBytes, Cluster cluster)
```

This method determines **which partition number** the record will be sent to.

---

### 🔹 Parameters Explained

| Parameter | Description |
| --- | --- |
| topic | Kafka topic name |
| key | Message key (Object form) |
| keyBytes | Serialized key |
| value | Message value |
| valueBytes | Serialized value |
| cluster | Kafka cluster metadata |

---

## 📊 Get Number of Partitions

```java
List<PartitionInfo> partitions = cluster.partitionsForTopic(topic);
int numPartitions = partitions.size();
```

- Fetches metadata about **all partitions of the topic**
- numPartitions holds the **total number of partitions**

---

## 🚫 Validate Key Presence and Type

```java
if (keyBytes == null || !(key instanceof String)) {
    throw new InvalidRecordException("Message is missing the key");
}
```

### Why this is important

- Enforces that:
    - Every message **must have a key**
    - The key **must be a String**
- Prevents undefined partitioning behavior

➡️ If the condition fails, Kafka **rejects the record immediately**

---

## 🇺🇸 Special Case: Key = "USA"

```java
if (((String) key).equals("USA")) {
    return numPartitions - 1;
}
```

### What this does

- If the message key is **exactly "USA"**:
    - The record is forced into the **last partition** (numPartitions - 1, since partitions are 0-based)

### ✅ Corrected (No Off-by-One Bug)

- Kafka partitions are **zero-based** (0 to numPartitions - 1)
- Returning numPartitions - 1 ensures it's the last valid partition

---

## 🔁 Partitioning All Other Keys

```java
return Math.abs(Utils.murmur2(keyBytes)) % (numPartitions - 1);
```

### How this works

1. Kafka’s **murmur2 hash function** is applied to the key
2. Math.abs() ensures non-negative values
3. Modulo (numPartitions - 1) ensures:
    - Keys are distributed **only among partitions 0 to (numPartitions - 2)**
    - The **last partition is reserved for "USA"**

---

## 🧹 close()

## Method

```java
@Override
public void close() {
}
```

- Called when Kafka shuts down the producer
- Used for cleanup (connections, threads, etc.)
- Empty here because **no resources are allocated**

---

## ✅ Final Summary

- ✔ Enforces **mandatory String keys**
- ✔ Routes all "USA" messages to a **dedicated partition** (last one)
- ✔ Distributes all other messages evenly using **hashing** across remaining partitions
- ✔ Demonstrates **custom partition control** in Kafka

**Conceptually:**

```
"USA"  ─────────▶ Last Partition (numPartitions - 1)
Others ─────────▶ Hash-based distribution (0 to numPartitions - 2)
```

This ensures "USA" orders are isolated, while others are balanced for scalability.

Reference: [Scalable Data Pipelines with Kafka - Partitions](https://www.educative.io/courses/scalable-data-pipelines-kafka/partitions)