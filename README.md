# Real-Time Data Warehouse (Mesh-Join Pipeline)

[![Java](https://img.shields.io/badge/Java-007396?style=flat&logoColor=white&logo=openjdk)](https://www.java.com/)
[![JDBC](https://img.shields.io/badge/JDBC-4479A1?style=flat&logoColor=white)](https://docs.oracle.com/javase/tutorial/jdbc/)
[![MySQL](https://img.shields.io/badge/MySQL-4479A1?style=flat&logoColor=white&logo=mysql)](https://www.mysql.com/)

A Java, multi-threaded ETL pipeline that emulates a real-time retail data stream, joins it against master data using the **Mesh-Join algorithm**, and loads the results into a MySQL star-schema data warehouse for analytical querying.

## How it works

Three pipeline stages run concurrently as independent threads, connected by bounded blocking queues:

1. **Producer** — streams a transactions CSV a few rows at a time (simulating a live feed) and groups them into fixed-size chunks.
2. **Transformer** — runs the Mesh-Join: a circular buffer holds rotating segments of the pre-computed customer × product reference data, and each incoming chunk is joined against the current segment on matching keys.
3. **Consumer** — loads the joined, transformed records into the dimensional warehouse schema (`Customers`, `Products`, `Suppliers`, `Stores`, `Time`, `Sales`) over JDBC, computing derived measures (e.g. sale amount) along the way.

```mermaid
flowchart LR
    subgraph Sources
        T[transactions.csv]
        C[customers.csv]
        P[products.csv]
    end

    C --> X[Cross join:<br/>customers x products]
    P --> X
    X --> CB[(Circular buffer<br/>rotating segments)]

    T -->|"stream 5 rows at a time"| PR["Producer thread<br/>chunks of 5 rows"]
    PR --> CQ[Chunk Queue]

    CQ --> MJ["Transformer thread<br/>Mesh-Join"]
    CB <--> MJ
    MJ --> TQ[Transformed Queue]

    TQ --> CN["Consumer thread<br/>JDBC loader"]
    CN --> DW[(MySQL Data Warehouse<br/>star schema)]
    DW --> AQ[Analytical queries]
```

### Mesh-Join algorithm

- **Input:** a chunked primary (streaming) dataset and a reference dataset held as rotating segments in a circular buffer, joined on a shared key.
- **Process:** for each chunk, join it against the buffer's current segment, transform matches into composite-keyed rows, then rotate the buffer to the next segment.
- **Output:** joined, transformed rows ready to load into the warehouse.

**Known trade-offs** (observed while building this): the circular buffer and reference data live in memory, so memory use grows with reference dataset size; joins depend on exact key matches (no fuzzy matching, so stray whitespace/newlines from copy-pasted data can break a join); and matching cost grows with data volume, making the naive approach slower at larger scale.

## Warehouse schema

A MySQL star schema with one fact table and five dimensions:

- **Fact:** `Sales` (order, product, customer, store, supplier, time, quantity, price, sale amount)
- **Dimensions:** `Products`, `Customers`, `Stores`, `Suppliers`, `Time` (with day/month/quarter/year/season/weekday attributes)

Schema DDL: [`SQL_scripts/warehouse_schema_implementation.sql`](SQL_scripts/warehouse_schema_implementation.sql)

## Tech stack

- Java (`java.util.concurrent` — `BlockingQueue`, `ConcurrentHashMap`, threads)
- JDBC
- MySQL

## Project structure

```
.
├── SQL_scripts/
│   └── warehouse_schema_implementation.sql   # star-schema DDL
└── meshjoin_code/
    ├── Main1.java          # wires queues, reads CSVs, starts the three threads
    ├── producer1.java      # streams the transactions CSV into chunks
    ├── transformer.java    # Mesh-Join + transform
    └── Consumer_Test.java  # loads joined data into the MySQL warehouse
```

## Setup & usage

1. Run `SQL_scripts/warehouse_schema_implementation.sql` against a MySQL instance to create the `warehouse` database and schema.
2. In `meshjoin_code/Main1.java`, set `firstCsvFilePath`, `secondCsvFilePath`, `thirdCsvFilePath` to your local paths for `transactions.csv`, `customers.csv`, and `products.csv` respectively.
3. Compile and run `Main1`. At the prompt, enter your JDBC warehouse URL, username, and password.
4. The producer, transformer, and consumer threads start automatically and stream data end-to-end into the warehouse.

## Notes / learnings

- Splitting the pipeline into concurrent stages (producer/transformer/consumer) improved throughput over a single-threaded pass, but required the design to account for performance from the start.
- Logging at each stage made it significantly easier to catch issues early during development.
