# mongo-consumer

Reads every telemetry packet from Kafka and saves it in MongoDB, so it stays after Kafka deletes it.
`archive-service` reads the saved packets.

## What it saves

Database `raven_archive`:

| Collection | What is in it |
|---|---|
| `telemetry_packets` | One document for each packet |
| `rejected_packets` | Packets that could not be saved as telemetry, with the original text |

A telemetry document:

| Field | Meaning |
|---|---|
| `droneId` | The drone, with the same id as in uav-manager |
| `arrivalUtc` | When the packet reached Kafka. Searches use this time |
| `klvUtc` | The original time of the flight |
| `telemetry` | The fields that RAVEN uses, as numbers, with the names of the engine |
| `other` | All the other fields, as text |

## Broken and missing data

- A missing field stays missing. It never becomes 0.
- A field that should be a number and is not one goes to `other`.
- A packet with broken JSON or without a drone id goes to `rejected_packets`.

## No lost and no double packets

It saves up to 500 packets together, and only then tells Kafka that they were read. After a crash
it reads the last packets again. Each packet has an id made from its place in Kafka, so MongoDB does
not save it twice.

When MongoDB is down, it tries again every 5 seconds and continues from the same place.

## Settings

In `appsettings.json`, or as environment variables, for example `Kafka__BootstrapServers`.

| Setting | Meaning |
|---|---|
| `Kafka:BootstrapServers`, `Kafka:Topic` | Where the telemetry comes from |
| `Kafka:GroupId` | Kafka remembers the last packet by this name. With a new name it starts from the oldest packet |
| `Mongo:ConnectionString`, `Mongo:Database` | The archive database |

## Run

Normally it runs in Docker, see the `devops` repository. Kafka and MongoDB must be running, and the
database must be created first with `create-indexes.js` from `archive-service`. To run it without Docker:

```
dotnet run
```
