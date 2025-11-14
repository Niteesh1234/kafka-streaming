# Apple Sales Kafka Stream

This application produces random "apple sale" events into a Kafka topic and consumes them to print and aggregate sales totals by region and variety.

## Prerequisites

- Node.js
- Docker and Docker Compose (Docker Desktop must be running)

## Setup

1. Start the Kafka environment:
   ```bash
   docker-compose up -d
   ```

2. Wait for Kafka to be ready (may take 30-60 seconds)

3. Create the Kafka topic:
   ```bash
   node create-topic.js
   ```

## Running the Application

1. Start the consumer in one terminal:
   ```bash
   node consumer.js
   ```

2. Start the producer in another terminal (it will produce one sale event per second):
   ```bash
   node producer.js
   ```

## What It Does

- **Producer**: Generates random apple sale events with:
  - Region: North, South, East, West
  - Variety: Gala, Fuji, Honeycrisp, Granny Smith
  - Quantity: 1-100 apples
  - Price: $0.50-$5.00 per apple
  - Total calculated as quantity × price

- **Consumer**: Processes events and:
  - Prints each consumed sale event
  - Aggregates total sales by region and variety combination
  - Displays sorted aggregate results every 5 different combinations
  - Shows final aggregates when stopped (Ctrl+C)

## Stopping

- Press Ctrl+C in both terminals to stop
- The consumer will display final aggregated results on exit
