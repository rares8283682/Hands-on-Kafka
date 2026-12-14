#  Lab 2 — Hands-On Kafka (CLI)

In this lab, you will interact directly with **Apache Kafka** using its **command-line tools**.
The goal is to understand Kafka’s **core concepts** by experimenting and exploring the CLI.

You are expected to search the documentation and discover the appropriate commands by yourself.

---

## Learning Objectives

By the end of this lab, you should understand and be able to explain:

- What a **topic** is and why it is a logical stream
- How **partitions** enable parallelism
- What a **producer** does
- What a **consumer** does
- How **offsets** track message positions
- What a **consumer group** is and how it shares workload
- What a **broker** is

---

##  Kafka Installation

Kafka must be run using **Docker**.

### Prerequisites
- Docker Desktop installed and running
- Basic familiarity with the terminal

You should be able to:
- Start Kafka using Docker
- Verify that Kafka and its dependencies are running

---

## Lab Tasks

### Task 1 — Start Kafka
- Start Kafka using Docker
- Verify that the Kafka broker is running

---

### Task 2 — Topics
- Create a topic named `transactions`
- Inspect the topic configuration
- Identify how many partitions the topic has

---

### Task 3 — Producers
- Start a Kafka producer
- Send multiple messages to the `transactions` topic
- Observe how messages are written to Kafka

---

### Task 4 — Consumers
- Start a Kafka consumer
- Read messages from the `transactions` topic
- Restart the consumer and observe what happens

---

### Task 5 — Offsets
- Identify how Kafka tracks which messages have been consumed
- Observe the effect of restarting consumers with and without replaying old messages

---

### Task 6 — Consumer Groups
- Start multiple consumers using the same consumer group
- Produce new messages
- Observe how the messages are distributed

---

## Reflection Questions (Answer in Your Own Words)

- Why are topics considered logical streams?
- Why does Kafka use partitions?
- What is the role of offsets?
- Why does each partition only allow one consumer per group?
- What happens if there are more consumers than partitions?

---

##  Notes
- Do **not** write application code for this lab
- Use only Kafka command-line tools
- Take notes of commands you discover and what they do

---

## Deliverable
Submit a short document explaining:
- What commands you used
- What you observed
- Answers to the reflection questions


---

## Commands Used & Observations

### Task 1 — Start Kafka
```bash
docker compose up -d
docker compose ps
```
**Observation:** Both `zookeeper` (port `2181`) and `kafka` (port `9092`) started and showed `Up`.

---

### Task 2 — Topics
```bash
# create a topic with 3 partitions
docker compose exec kafka kafka-topics --bootstrap-server kafka:29092 --create --topic transactions --partitions 3 --replication-factor 1

# list all topics
docker compose exec kafka kafka-topics --bootstrap-server kafka:29092 --list

# inspect topic configuration and partitions
docker compose exec kafka kafka-topics --bootstrap-server kafka:29092 --describe --topic transactions
```
**Observed output:**
```text
Topic: transactions	PartitionCount: 3	ReplicationFactor: 1	Configs:
	Topic: transactions	Partition: 0	Leader: 1	Replicas: 1	Isr: 1
	Topic: transactions	Partition: 1	Leader: 1	Replicas: 1	Isr: 1
	Topic: transactions	Partition: 2	Leader: 1	Replicas: 1	Isr: 1
```
The `transactions` topic has **3 partitions** (`0`, `1`, `2`), all led by broker `1`.

---

### Task 3 — Producers
```bash
# interactive producer
docker compose exec kafka kafka-console-producer --bootstrap-server kafka:29092 --topic transactions

# or stream rows from transactions.csv
head -n 11 transactions.csv | tail -n 10 | docker compose exec -T kafka kafka-console-producer --bootstrap-server kafka:29092 --topic transactions
```
**Observation:** Each line sent becomes one message in Kafka. Without a message key, the producer uses sticky partitioning and sends a small batch together to one partition (here, Partition `0` received all 10 messages).

---

### Task 4 — Consumers
```bash
# read all existing messages from the beginning
docker compose exec kafka kafka-console-consumer --bootstrap-server kafka:29092 --topic transactions --group cli-group --from-beginning

# restart without --from-beginning (reads only new messages)
docker compose exec kafka kafka-console-consumer --bootstrap-server kafka:29092 --topic transactions --group cli-group
```
**Observation:** With `--from-beginning` on a fresh group, all 10 historical rows were printed. On restart without `--from-beginning`, nothing old was re-printed because `cli-group` had already committed offset `10` and now waits for new messages.

---

### Task 5 — Offsets
```bash
# check committed offsets and lag for a consumer group
docker compose exec kafka kafka-consumer-groups --bootstrap-server kafka:29092 --describe --group cli-group

# reset offsets back to 0 to replay old messages
docker compose exec kafka kafka-consumer-groups --bootstrap-server kafka:29092 --group cli-group --topic transactions --reset-offsets --to-earliest --execute
```
**Observed output:**
```text
GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG
cli-group       transactions    0          10              10              0
cli-group       transactions    1          0               0               0
cli-group       transactions    2          0               0               0
```
Kafka stores each group's position in `__consumer_offsets`. When `CURRENT-OFFSET == LOG-END-OFFSET`, `LAG` is `0`. Resetting offsets (or using a new `--group` with `--from-beginning`) replays old messages.

---

### Task 6 — Consumer Groups
```bash
# Terminal 1 & Terminal 2 (same group)
docker compose exec kafka kafka-console-consumer --bootstrap-server kafka:29092 --topic transactions --group workers

# Terminal 3 (produce keyed messages so they spread across partitions)
docker compose exec kafka kafka-console-producer --bootstrap-server kafka:29092 --topic transactions --property parse.key=true --property key.separator=,
```
**Observation:** Because `transactions` has 3 partitions, starting 2 consumers in the same `workers` group assigns 2 partitions to one consumer and 1 partition to the other. Each message is delivered to **only one** consumer in the group, sharing the workload.

---

## Answers to Reflection Questions

1. **Why are topics considered logical streams?**
   A topic is a named feed that producers write to and consumers read from, without needing to know which physical partitions or broker files store the bytes underneath.

2. **Why does Kafka use partitions?**
   Partitions split a topic into smaller ordered logs so data can be spread across brokers and **multiple consumers can read in parallel**, while still keeping strict FIFO order within each individual partition.

3. **What is the role of offsets?**
   An offset is the sequential ID of a message inside a partition (`0, 1, 2, ...`). Kafka uses committed offsets per consumer group so a consumer knows where to resume after a restart and can rewind to replay past events.

4. **Why does each partition only allow one consumer per group?**
   If two consumers in the same group read the same partition at the same time, they would process duplicate messages and break ordering guarantees. Assigning each partition to at most one consumer per group keeps order and avoids duplicate work.

5. **What happens if there are more consumers than partitions?**
   The extra consumers stay **idle** with zero partitions assigned (e.g., with 3 partitions and 4 consumers in a group, 3 consumers work and the 4th sits idle as a standby).
