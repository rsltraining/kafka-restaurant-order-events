# Restaurant Franchise Order Event Processing

A Docker Compose Kafka demo for producing restaurant order events and consuming them independently in Kitchen, Inventory, and Customer Notification services. Each service subscribes to `restaurant.orders.created` using its own consumer group. The producer uses `restaurant_id` as the Kafka key so one restaurant's events consistently map to one partition.

## Requirements

- Docker Desktop with Docker Compose v2
- Python 3.10+ and pip for the CLI producer and unit tests
- `confluent-kafka` Python package (install from `requirements.txt`)

## Start Kafka and create the topic

Start Docker Desktop first, then from the repository directory:

```bash
docker compose up -d kafka
docker compose ps
```

Wait until Kafka reports healthy, then create the three-partition topic:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9092 \
  --create --if-not-exists \
  --topic restaurant.orders.created \
  --partitions 3 \
  --replication-factor 1
```

Verify topic configuration:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9092 \
  --describe --topic restaurant.orders.created
```

This is a single-broker local learning setup, so its topic replication factor is one. The three partitions demonstrate key-based partition assignment; this local setup is not intended for production availability.

## Start the independent consumers

Start the services; Compose builds the Python consumer image:

```bash
docker compose up -d --build kitchen inventory notifications
docker compose logs -f kitchen inventory notifications
```

Their group IDs are `kitchen-service`, `inventory-service`, and `customer-notification-service`. Because each has a different group, each service receives its own copy of every order event.

In another terminal, inspect group membership and offsets:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka:9092 --list
```

## Produce restaurant orders

The producer runs as a one-off Compose container and uses the CLI arguments to create an order:

```bash
docker compose run --rm producer \
  --restaurant-id RESTAURANT-101 \
  --customer-name "Alex Morgan" \
  --items "Margherita Pizza" "Lemonade"

docker compose run --rm producer \
  --restaurant-id RESTAURANT-102 \
  --customer-name "Sam Lee" \
  --items "Veggie Burger" "Fries"
```

The producer prints the event, key, topic, partition, and offset after broker acknowledgement. Send another order for `RESTAURANT-101`: it will report the same partition as the earlier `RESTAURANT-101` order. Different restaurant keys may map to the same partition by chance; a key guarantees stable routing, not a unique partition per restaurant.

To inspect stored records, including their keys and partitions:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 \
  --topic restaurant.orders.created \
  --from-beginning \
  --property print.key=true \
  --property print.partition=true \
  --property key.separator=" | "
```

## Demonstrate failure isolation and recovery

1. Keep the service logs visible:

   ```bash
   docker compose logs -f kitchen inventory notifications
   ```
2. Stop only Inventory:

   ```bash
   docker compose stop inventory
   ```
3. Produce several events for both outlets. Kitchen and Notifications continue processing while Inventory is stopped.
4. Restart Inventory:

   ```bash
   docker compose start inventory
   docker compose logs -f inventory
   ```
5. Inventory resumes at its last synchronously committed offset and processes the events published while it was down.

Consumers disable automatic commits and commit each message synchronously only after successful processing. A record is printed before its offset is committed.

## Replay old events

Stop the selected group before resetting its offsets. This example replays all events for Kitchen:

```bash
docker compose stop kitchen
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka:9092 \
  --group kitchen-service \
  --topic restaurant.orders.created \
  --reset-offsets --to-earliest --execute
docker compose start kitchen
docker compose logs -f kitchen
```

The Kitchen group reprocesses records from the beginning. The other consumer groups are unaffected.

## Tests and shutdown

```bash
python3 -m pip install -r requirements.txt
python3 -m unittest discover -s tests -v
docker compose down
```

`docker compose down -v` also removes the local Kafka data volume and topic data.

## Screen recording guide

Record a short terminal demo with these windows or tabs visible:

1. Show `docker compose ps`, the topic creation/description (three partitions), and the three consumer group IDs.
2. Start the three consumers and show each reporting its own group.
3. Produce two orders for `RESTAURANT-101` and one for `RESTAURANT-102`. Show producer metadata: the two `RESTAURANT-101` events must share a partition. Show all three consumer logs processing the events independently.
4. Stop Inventory with `docker compose stop inventory`, produce a new order, and show Kitchen and Notifications process it while Inventory is stopped.
5. Start Inventory again and show it process the pending order from its committed offset.
6. Stop Kitchen, run the offset reset command to `--to-earliest`, start Kitchen, and show old orders replaying. Show that the other services are not reset.

Keep the demo concise and make sure order keys, partition numbers, group names, stopped/restarted service, and replayed records are readable. The recording file is intentionally left for the trainee to capture.
