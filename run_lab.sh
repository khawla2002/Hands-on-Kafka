#!/bin/bash
# Runs the Kafka command-line tools of every task, saves the output in results/
# and writes the observations in README.md. Your answers in README.md are kept.
set -Eeo pipefail
cd "$(dirname "$0")"
mkdir -p results
rm -f results/*.txt
OUT=/dev/null
trap 'echo; echo "STOPPED at line $LINENO. Copy everything from the last == line and send it."' ERR

B="--bootstrap-server localhost:9092"
SHOW="--property print.partition=true --property print.offset=true --property print.key=true"
TOPIC=transactions

fail() { echo; echo "STOPPED: $1. Copy everything from the last == line and send it."; exit 1; }
say() { echo "$@" | tee -a "$OUT"; }
# print a command, then run it
run() { say; say "\$ $1"; eval "$1" 2>&1 | tee -a "$OUT"; }
# same for a consumer: it stops by itself after 10 s without a message, which
# Kafka reports as a timeout error, so that error is hidden
consume() {
  say; say "\$ $1"
  { eval "$1" 2>&1 || true; } | grep -v -e 'TimeoutException' -e 'Error processing message' | tee -a "$OUT" > .last
  cat .last
}
# number of messages the last consumer read
got() { grep -c '^Partition:' .last || true; }
# lines A to B of the csv, as "user_id:line" (the user is the message key)
rows() { sed -n "$1,$2p" data/transactions.csv | awk -F, '{print $2":"$0}'; }
send() {
  run "sed -n '$1,$2p' data/transactions.csv | awk -F, '{print \$2\":\"\$0}' | docker exec -i kafka-cli-lab ./kafka-console-producer.sh $B --topic $TOPIC --property parse.key=true --property key.separator=:"
  say "($(rows "$1" "$2" | wc -l | tr -d ' ') messages sent)"
}

echo "== Task 1/6: start Kafka"
if ! docker info >/dev/null 2>&1; then
  [ "$(uname)" = "Darwin" ] && open -a Docker
  echo "Waiting for Docker..."
  n=0
  until docker info >/dev/null 2>&1; do
    n=$((n + 1)); [ $n -lt 90 ] || fail "Docker did not start"
    sleep 2
  done
fi
docker compose down -v >/dev/null 2>&1 || true
OUT=results/task1_start.txt
say; say "\$ docker compose up -d"
docker compose up -d
n=0
until docker exec kafka-cli-lab ./kafka-topics.sh $B --list >/dev/null 2>&1; do
  n=$((n + 1)); [ $n -lt 40 ] || fail "the broker did not answer"
  sleep 2
done
run "docker ps --filter name=kafka-cli-lab"
run "docker exec kafka-cli-lab ./kafka-metadata-quorum.sh $B describe --status"

echo; echo "== Task 2/6: topics"
OUT=results/task2_topics.txt
run "docker exec kafka-cli-lab ./kafka-topics.sh $B --create --topic $TOPIC --partitions 3 --replication-factor 1"
run "docker exec kafka-cli-lab ./kafka-topics.sh $B --list"
run "docker exec kafka-cli-lab ./kafka-topics.sh $B --describe --topic $TOPIC"
run "docker exec kafka-cli-lab ./kafka-configs.sh $B --describe --all --topic $TOPIC"
PARTS=$(grep -o 'PartitionCount: *[0-9]*' "$OUT" | grep -o '[0-9]*$')
RETENTION=$(grep -o ' retention.ms=[0-9]*' "$OUT" | head -1 | grep -o '[0-9]*$')

echo; echo "== Task 3/6: producer"
OUT=results/task3_producer.txt
send 2 21
run "docker exec kafka-cli-lab ./kafka-get-offsets.sh $B --topic $TOPIC"
ENDS=$(grep "^$TOPIC:" "$OUT" | awk -F: '{printf "%spartition %s: %s", (NR>1 ? ", " : ""), $2, $3}')

echo; echo "== Task 4/6: consumer"
OUT=results/task4_consumer.txt
C="docker exec kafka-cli-lab ./kafka-console-consumer.sh $B --topic $TOPIC --timeout-ms 10000 $SHOW"
say; say "# First start, reading from the beginning"
consume "$C --from-beginning"; T4A=$(got)
ORDER=$(awk '/^Partition:/{split($NF,x,","); split($0,f,"\t"); split(f[4],v,","); printf "%s%s", (n++ ? ", " : ""), v[1]}' .last)
KEYS=$(awk -F'\t' '/^Partition:/{if (($3 in p) && p[$3]!=$1) bad=1; p[$3]=$1} END{print bad ? "no" : "yes"}' .last)
say; say "# Restart with the same command"
consume "$C --from-beginning"; T4B=$(got)
say; say "# Restart without --from-beginning"
consume "$C"; T4C=$(got)
[ "$T4A" = 20 ] || fail "the consumer read $T4A messages instead of 20"

echo; echo "== Task 5/6: offsets"
OUT=results/task5_offsets.txt
G="docker exec kafka-cli-lab ./kafka-consumer-groups.sh $B"
say; say "# First start of the group offsets-demo"
consume "$C --group offsets-demo --from-beginning"; T5A=$(got)
run "$G --describe --group offsets-demo"
say; say "# Restart, same command"
consume "$C --group offsets-demo --from-beginning"; T5B=$(got)
say; say "# 5 new messages while the consumer is stopped"
send 22 26
run "$G --describe --group offsets-demo"
LAG=$(awk '$1=="offsets-demo"{s=$6} $1=="offsets-demo"{t+=s} END{print t}' "$OUT")
say; say "# Restart: only the new messages"
consume "$C --group offsets-demo"; T5C=$(got)
say; say "# Replay: move the group back to the first offset"
run "$G --group offsets-demo --topic $TOPIC --reset-offsets --to-earliest --execute"
consume "$C --group offsets-demo"; T5D=$(got)
[ "$T5A" = 20 ] && [ "$T5C" = 5 ] || fail "the group read $T5A then $T5C messages instead of 20 then 5"

echo; echo "== Task 6/6: consumer groups"
OUT=results/task6_groups.txt
# group_test N FIRST LAST: N consumers in one group, then new messages
group_test() {
  local n=$1 g="team-of-$1" i try pids=""
  say; say "# $n consumers in the group $g"
  for i in $(seq 1 "$n"); do
    say "\$ docker exec kafka-cli-lab ./kafka-console-consumer.sh $B --topic $TOPIC $SHOW --group $g --consumer-property client.id=consumer-$i"
    docker exec kafka-cli-lab ./kafka-console-consumer.sh $B --topic $TOPIC $SHOW --group "$g" \
      --consumer-property client.id=consumer-$i >".c$i" 2>/dev/null &
  done
  # wait until all have joined and the partitions are shared
  try=0
  until [ "$($G --describe --group "$g" --members --verbose 2>/dev/null | grep -c " consumer-")" = "$n" ] &&
        $G --describe --group "$g" --state 2>/dev/null | grep -q Stable; do
    try=$((try + 1)); [ $try -lt 40 ] || fail "the $n consumers did not join the group"
    sleep 1
  done
  run "$G --describe --group $g --members --verbose"
  send "$2" "$3"
  local want=$(($3 - $2 + 1))
  try=0
  until [ "$(cat .c[0-9] | grep -c '^Partition:')" -ge "$want" ]; do
    try=$((try + 1)); [ $try -lt 40 ] || fail "the group did not read the $want messages"
    sleep 1
  done
  docker exec kafka-cli-lab pkill -f ConsoleConsumer || true
  wait
  SHARE=""
  for i in $(seq 1 "$n"); do
    say; say "# Read by consumer-$i"
    tee -a "$OUT" < ".c$i"
    local count parts
    count=$(grep -c '^Partition:' ".c$i" || true)
    # last column of the members table: (0,1), or - when it has no partition
    parts=$(awk -v g="$g" -v c="consumer-$i" '$1==g && $4==c {print $NF}' "$OUT" | tr -d '()')
    if [ "$parts" = "-" ]; then parts="none"; fi
    SHARE="$SHARE| $n | consumer-$i | $count | $parts |
"
    rm -f ".c$i"
  done
}
group_test 2 27 56;  SHARE2=$SHARE
group_test 3 57 86;  SHARE3=$SHARE
group_test 4 147 176; SHARE4=$SHARE
rm -f .last

# README.md: new observations, same answers
ANSWERS=$(sed -n '/^## Reflection questions/,$p' README.md)
HEAD=$(sed -n '1,/^## What I observed/p' README.md)
cat > README.md <<EOF
$HEAD

These numbers come from the last run of \`run_lab.sh\`. The full output is in \`results/\`.

**Task 1.** The container runs one broker, which is also the controller, so there is no ZooKeeper.

**Task 2.** The topic \`$TOPIC\` has $PARTS partitions and one copy of each. Messages are kept for $((RETENTION / 86400000)) days, even after they are read.

**Task 3.** The 20 messages were split between the partitions ($ENDS). All messages of one user in the same partition: $KEYS, because the user is the message key.

**Task 4.**

| Consumer without a group | Messages read |
|---|---|
| First start with \`--from-beginning\` | $T4A |
| Restart with \`--from-beginning\` | $T4B |
| Restart without it | $T4C |

The transactions were sent in the order 1 to 20 and read in this order: $ORDER. The order is only kept inside each partition.

**Task 5.** The group saves its position in each partition, shown as \`CURRENT-OFFSET\`. \`LAG\` is the number of messages not read yet.

| Consumer in the group \`offsets-demo\` | Messages read |
|---|---|
| First start | $T5A |
| Restart, nothing new | $T5B |
| Restart after 5 new messages (lag was $LAG) | $T5C |
| After resetting the offsets to the start | $T5D |

**Task 6.** 30 new messages were sent to each group.

| Consumers in the group | Consumer | Messages read | Partitions assigned |
|---|---|---|---|
$SHARE2$SHARE3$SHARE4
$ANSWERS
EOF

docker compose down -v >/dev/null 2>&1 || true
echo
echo "LAB FINISHED. Now answer the 5 questions at the end of README.md."
