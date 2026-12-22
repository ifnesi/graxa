# Queues for Kafka demo

A kitchen on Kafka share groups (Queues for Kafka, KIP-932): a waiter sends orders, and chefs in
one share group take them, each order held by one chef at a time. A chef can accept, reject or release an
order. A rejected order, or one released until it reaches the delivery limit, goes to the
group's dead-letter queue (KIP-1191). The [Gx DLQ Manager](../graxa-dlq/README.md) shows why each
order failed and re-drives it to the kitchen.

![Queues for Kafka demo: a waiter sends three orders to qfk.orders; Chef-1, in the share group qfk-chefs, accepts one, rejects one and releases the third until the delivery limit of 3, so the broker writes two records to dlq.qfk.orders; the Gx DLQ Manager shows both with the broker's reason, opens one with the original read from qfk.orders, its group and deliveries, and re-drives both; Chef-1 gets them again as new records with delivery 1 and accepts them, and History shows each re-drive](../docs/qfk-demo.gif)

| Service | What it is |
| --- | --- |
| `qfk-broker` | Confluent Platform 8.4 (Kafka 4.4), one node. From the host: `localhost:9192` |
| `qfk-setup` | One-shot: enables share group DLQs, creates the topics and configures the chefs' group |
| `qfk-demo` | The `waiter` and `chef` commands, run with `docker compose exec` |
| `qfk-dlq-manager` | The Gx DLQ Manager at <http://localhost:8180>, signed in as `local-tester` |

The chefs' group `qfk-chefs` reads `qfk.orders`. Its dead-letter queue is `dlq.qfk.orders`, and
an order that fails its third delivery (rejected, released or its lock expired) is dead-lettered
(`share.delivery.count.limit=3`); accepting it on the third delivery still works.

## Run it

Requirements: Docker with Compose. From this folder:

```bash
docker compose up -d --build
```

The demo publishes its ports on `127.0.0.1` (IPv4 loopback) for local use only.

The first build takes a few minutes (it builds the DLQ Manager). Then open three terminals, all
in this folder:

```bash
docker compose exec qfk-demo chef Chef-1    # terminal 1
docker compose exec qfk-demo chef Chef-2    # terminal 2
docker compose exec qfk-demo waiter         # terminal 3
```

1. In the waiter, press ENTER three times.
2. Accept one order (`A`). Reject another (`R`): it goes straight to the dead-letter queue.
3. Release a third one (`E`) each time a chef gets it. Its delivery count grows; releasing it
   on the third delivery dead-letters it.
4. Open <http://localhost:8180> and pick `dlq.qfk.orders`. You see two records:
   - **Reason** is the broker's message: `Offset rejected by client.` or
     `Offset delivery count exceeded the threshold.`
   - Open one: the drawer shows the **original** order, read from `qfk.orders` (the broker
     writes only headers to the dead-letter queue), with its group and delivery count.
5. Select both and **Re-drive**. The chefs get the orders again, as new records with delivery
   count 1. **History** shows who re-drove what, and when.

To stop, `docker compose down`. That also deletes every topic and the History: the broker keeps
its data inside its container.

## From the command line

The same story with `graxa-dlq.sh`, the DLQ Manager's command line, run on your machine. It uses
the app's code and configuration, so the page and History see what it does.

![Gx DLQ Manager command line demo: graxa-dlq.sh --help lists every command and option, the configuration sources and the exit codes; client.properties says where Kafka is (and would hold the credentials) and application.yaml configures the DLQ; Chef-1 rejects one order and releases another until the delivery limit, so the broker dead-letters both; messages lists both DLQ records with the broker's reason and the web UI's status, then filters them by reason; redrive is a dry run; archive marks one record with a note, as alice; redrive --execute re-drives the other and skips the archived one; Chef-1 gets the order again with delivery 1; history shows the archive and the re-drive, who did them and where Kafka wrote the copy](../docs/qfk-cli-demo.gif)

It needs JDK 21. The launcher is [`graxa-dlq/scripts/graxa-dlq.sh`](../graxa-dlq/scripts/graxa-dlq.sh);
in the repository it builds the jar first (a few minutes the first time). It takes two files:

- `--command-config client.properties`: the Kafka client settings, as for Kafka's own tools, here only
  `bootstrap.servers=localhost:9192` (a secured cluster adds its credentials there);
- `--config application.yaml`: the app's settings, the same file the `qfk-dlq-manager` service
  uses (the DLQ, the audit topic, the transactional ID). `--execute` needs it.

After steps 1 to 3 above, in a fourth terminal in this folder:

```bash
export PATH="$PWD/../graxa-dlq/scripts:$PATH"
graxa-dlq.sh --help     # every command and option, the configuration sources, the exit codes
graxa-dlq.sh messages --command-config client.properties --config application.yaml --last 15m
graxa-dlq.sh redrive  --command-config client.properties --config application.yaml --offsets 0:0,0:1
graxa-dlq.sh archive  --command-config client.properties --config application.yaml --offsets 0:1 \
  --note "kitchen closed" --user alice --execute
graxa-dlq.sh redrive  --command-config client.properties --config application.yaml --offsets 0:0,0:1 \
  --user alice --execute
graxa-dlq.sh history  --command-config client.properties --config application.yaml
```

`messages` shows each record's `partition:offset`; use yours in `--offsets`. `redrive` without
`--execute` is a dry run. Without `--user`, the audit records `cli:<your OS user>`. For scripts,
add `--json` to any command: JSON Lines on stdout, one object per record, and the exit code says
how it went. See
[graxa-dlq README · Command line](../graxa-dlq/README.md#command-line).

## Notes

- **Share groups need `share.version=2`** on the cluster for dead-letter queues; `qfk-setup`
  finalizes it.
- **The DLQ topic** must start with the broker's `errors.deadletterqueue.topic.name.prefix`
  (default `dlq.`) and set `errors.deadletterqueue.group.enable=true`. The group names it in
  `errors.deadletterqueue.topic.name`.
- **The broker writes only six context headers by default** (`__dlq.errors.*`: source topic,
  partition and offset, group, delivery count and message). With
  `errors.deadletterqueue.copy.record.enable=true` it also copies the key and value, but never
  the original headers. Either way the DLQ Manager re-drives the original from the source topic,
  so it needs Read there, and an original past the source topic's retention can no longer be
  re-driven ([Share group DLQs](../graxa-dlq/README.md#share-group-dlqs-queues-for-kafka)).
- **The chefs read committed records only** (`share.isolation.level=read_committed`): a re-drive
  is a Kafka transaction, so its orders appear once it commits.
- **A slow chef loses the order.** A chef holds an order for up to one minute from when it got
  it (`share.record.lock.duration.ms`, the broker's maximum), so with several orders in one poll
  the later ones' minute is already running. After that the order goes back to the queue
  (or, on its third delivery, to the dead-letter queue). The broker can reject a late answer,
  but on the last delivery it can also ignore it without an error. So the chef estimates the
  lock's end from when the poll returned (the lock starts a little earlier): after that, it
  reports the broker's error ("Not saved") or warns that the answer may not have been saved.
- **The Key column shows `-`** for this DLQ: the broker writes no key unless it copies the record.
  The Source column names each order; the message details show its key, and History once it is
  re-driven.
