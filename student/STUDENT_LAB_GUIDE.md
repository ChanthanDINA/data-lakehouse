# Student Lab Guide – Week 8
## Build a Mini Enterprise Data Lakehouse

**Duration:** 3 hours | **Team:** 3–4 students | **Equipment:** one 8 GB laptop per team

### Scenario

A fictional Cambodian financial-services company wants to analyze payment activity by day, currency, customer and city. Your team is the data engineering squad. Build a small lakehouse that accepts raw CSV and JSON, cleans the data, stores managed Iceberg tables and answers business questions.

### Learning outcomes

By the end, your team can:
1. Explain the roles of a data lake, a table format and a query/processing engine.
2. Ingest CSV and JSON into a Bronze layer.
3. use Spark to clean and standardize data into Silver.
4. Build Gold analytical tables.
5. Query the lakehouse and explain why duplicate removal matters.
6. Describe what Iceberg metadata and snapshots provide.

### Team roles

Assign roles quickly; rotate if time allows:
- **Platform engineer:** starts Docker and verifies the environment.
- **Data engineer:** runs and explains Spark transformations.
- **Analytics engineer:** runs SQL and validates business results.
- **Documentation lead:** captures evidence and prepares the 2-minute demo.

For a three-person team, combine documentation with analytics.

### Part A – Start the environment (20 minutes)

On one laptop per team, open a terminal in the project directory:

```bash
docker compose up -d --build
docker compose exec lakehouse-lab bash
```

Inside the container:

```bash
python /workspace/scripts/generate_data.py
```

Confirm that the three generated files exist:

```bash
ls -lh /workspace/data/generated
```

### Part B – Build the lakehouse (55 minutes)

Run:

```bash
bash /workspace/scripts/run_lab.sh
```

The first run may take several minutes while Spark downloads the Iceberg runtime.

Observe the output:
- Bronze transaction count should be **1,205**.
- Silver transaction count should be **1,200**, because five duplicate transaction IDs are removed.
- Customers: **80**.
- Gold tables should be created.

If the build succeeds, inspect the local warehouse:

```bash
find /workspace/warehouse -maxdepth 4 -type f | head -30
```

### Part C – Business analytics (35 minutes)

Run the provided SQL queries:

```bash
spark-submit --master local[2] --driver-memory 2g \
  --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.9.1 \
  --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
  --conf spark.sql.catalog.lake=org.apache.iceberg.spark.SparkCatalog \
  --conf spark.sql.catalog.lake.type=hadoop \
  --conf spark.sql.catalog.lake.warehouse=file:///workspace/warehouse \
  /workspace/scripts/run_queries.py
```

Discuss:
1. Which transaction status occurs most often?
2. Which city has the highest transaction amount? Consider that USD and KHR must not be added together.
3. Why does the Silver table have fewer rows than Bronze?
4. Which Gold table would be useful to a business manager, and why?

### Part D – Iceberg metadata and time travel (25 minutes)

Use Spark SQL with the same Iceberg configuration. In a Python Spark script or interactive PySpark session, inspect:

```sql
SELECT * FROM lake.silver.transactions.snapshots;
SELECT * FROM lake.silver.transactions.history;
SELECT * FROM lake.silver.transactions.files;
```

Discuss what a snapshot represents and why a table format is more capable than a folder of Parquet files alone.

**Optional if time permits:** create a second version of a small Iceberg table, inspect its snapshots, and query a previous snapshot using Iceberg's `VERSION AS OF` syntax. Do not spend class time troubleshooting this optional task.

### Deliverables

Submit one team folder containing:
- `team-name.txt` with team members and assigned roles.
- Screenshot of successful build output and Bronze/Silver row counts.
- Screenshot or copied output of at least three SQL queries.
- A short architecture diagram or written explanation of Bronze → Silver → Gold.
- Answers to the four business questions above.
- A 2-minute demonstration.

### Submission questions

1. What is the difference between raw Bronze data and cleaned Silver data?
2. What problem did duplicate removal solve?
3. Why should the team not sum USD and KHR amounts into one total without currency conversion?
4. What additional services would be required to make this a shared enterprise platform?

### Cleanup

Exit the container, then run:

```bash
docker compose down
```

Keep the `warehouse` directory until your instructor has checked the submission.
