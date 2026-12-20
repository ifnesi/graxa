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

## Notes

- **Share groups need `share.version=2`** on the cluster for dead-letter queues; `qfk-setup`
  finalizes it.
- **The DLQ topic** must start with the broker's `errors.deadletterqueue.topic.name.prefix`
  (default `dlq.`) and set `errors.deadletterqueue.group.enable=true`. The group names it in
  `errors.deadletterqueue.topic.name`.
- **The broker writes only six context headers by default** (`__dlq.errors.*`: source topic,
  partition and offset, group, delivery count and message). With
  `errors.deadletterqueue.copy.record.enable=true` it also copies the key and value, but never
  the original headers. Either way the DLQ Manager (`share-group: true` in
  [application.yaml](application.yaml)) reads the original from the source topic, so it needs
  Read there, and an original past the source topic's retention can no longer be re-driven.
- **The chefs read committed records only** (`share.isolation.level=read_committed`): a re-drive
  is a Kafka transaction, so its orders appear once it commits.
- **A slow chef loses the order.** A chef holds an order for up to one minute from when it got
  it (`share.record.lock.duration.ms`, the broker's maximum), so with several orders in one poll
  the later ones' minute is already running. After that the order goes back to the queue
  (or, on its third delivery, to the dead-letter queue), and the chef reports that its answer
  was not saved.
- **The grid has no Key column** for this DLQ: the broker writes no key. The Source column names
  each order; the message details show its key, and History once it is re-driven.
