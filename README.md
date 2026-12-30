# Lab 2 — Hands-On Kafka (CLI)

Only the Kafka command-line tools are used. `run_lab.sh` runs them one after the other.

```bash
bash run_lab.sh
```

## Commands used

All of them run inside the Kafka container (`docker exec kafka-cli-lab ./<tool>`)
with `--bootstrap-server localhost:9092`.

| Task | Command | What it does |
|---|---|---|
| 1 | `docker compose up -d` | Starts Kafka |
| 1 | `docker ps` | Shows that the container is running |
| 1 | `kafka-metadata-quorum.sh describe --status` | Shows that the broker answers |
| 2 | `kafka-topics.sh --create --topic transactions --partitions 3 --replication-factor 1` | Creates the topic |
| 2 | `kafka-topics.sh --list` | Lists the topics |
| 2 | `kafka-topics.sh --describe --topic transactions` | Shows the partitions, their leader and their copies |
| 2 | `kafka-configs.sh --describe --all --topic transactions` | Shows the topic configuration |
| 3 | `kafka-console-producer.sh --topic transactions --property parse.key=true --property key.separator=:` | Sends each input line as a message with a key |
| 3 | `kafka-get-offsets.sh --topic transactions` | Shows the next offset of each partition |
| 4 | `kafka-console-consumer.sh --topic transactions --from-beginning` | Reads the topic from the first message |
| 4 | `kafka-console-consumer.sh --topic transactions` | Reads only messages sent from now on |
| 5, 6 | `kafka-console-consumer.sh --topic transactions --group <name>` | Reads as a member of a consumer group |
| 5 | `kafka-consumer-groups.sh --describe --group <name>` | Shows the saved offsets and the lag |
| 5 | `kafka-consumer-groups.sh --group <name> --topic transactions --reset-offsets --to-earliest --execute` | Moves the group back to the start |
| 6 | `kafka-consumer-groups.sh --describe --group <name> --members --verbose` | Shows which consumer has which partition |

## What I observed

These numbers come from the last run of `run_lab.sh`. The full output is in `results/`.

**Task 1.** The container runs one broker, which is also the controller, so there is no ZooKeeper.

**Task 2.** The topic `transactions` has 3 partitions and one copy of each. Messages are kept for 7 days, even after they are read.

**Task 3.** The 20 messages were split between the partitions (partition 0: 9, partition 1: 3, partition 2: 8). All messages of one user in the same partition: yes, because the user is the message key.

**Task 4.**

| Consumer without a group | Messages read |
|---|---|
| First start with `--from-beginning` | 20 |
| Restart with `--from-beginning` | 20 |
| Restart without it | 0 |

The transactions were sent in the order 1 to 20 and read in this order: 4, 5, 18, 1, 2, 3, 7, 9, 11, 19, 20, 6, 8, 10, 12, 13, 14, 15, 16, 17. The order is only kept inside each partition.

**Task 5.** The group saves its position in each partition, shown as `CURRENT-OFFSET`. `LAG` is the number of messages not read yet.

| Consumer in the group `offsets-demo` | Messages read |
|---|---|
| First start | 20 |
| Restart, nothing new | 0 |
| Restart after 5 new messages (lag was 5) | 5 |
| After resetting the offsets to the start | 25 |

**Task 6.** 30 new messages were sent to each group.

| Consumers in the group | Consumer | Messages read | Partitions assigned |
|---|---|---|---|
| 2 | consumer-1 | 18 | 0,1 |
| 2 | consumer-2 | 12 | 2 |
| 3 | consumer-1 | 15 | 0 |
| 3 | consumer-2 | 3 | 1 |
| 3 | consumer-3 | 12 | 2 |
| 4 | consumer-1 | 20 | 0 |
| 4 | consumer-2 | 1 | 1 |
| 4 | consumer-3 | 9 | 2 |
| 4 | consumer-4 | 0 | none |

## Reflection questions

## Reflection questions

**Why are topics considered logical streams?**

A topic is one named flow of messages, and new messages are always added at the end. It is "logical" because we use a single name, while the data is really stored in several partitions.

**Why does Kafka use partitions?**

Partitions split a topic so that several consumers can read it at the same time, which makes it scalable. Order is only guaranteed inside one partition, so messages with the same key go to the same partition.

**What is the role of offsets?**

An offset is the position of a message in its partition. The consumer group saves its offsets, so it can continue where it stopped after a restart, or go back and read old messages again.

**Why does each partition only allow one consumer per group?**

It keeps the messages of a partition in order and avoids two consumers of the same group processing the same message.

**What happens if there are more consumers than partitions?**

The extra consumers receive nothing and stay idle. With 3 partitions and 4 consumers, one consumer waits, and it can take over if another one stops.
