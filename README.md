# Snowflake Sales Data Pipeline

## Project Overview

This project demonstrates an end-to-end ELT (Extract, Load, Transform) pipeline using Snowflake. It covers data ingestion, incremental data processing, automation, and data recovery using core Snowflake features.

## Technologies Used

- Snowflake
- SQL
- Internal Stage
- File Format
- COPY INTO
- Streams
- Tasks
- MERGE
- Time Travel
- Zero-Copy Cloning

## Project Architecture

```
CSV File
   │
   ▼
Internal Stage
   │
COPY INTO
   ▼
SALES_RAW
   │
Stream (CDC)
   ▼
Task
   │
MERGE
   ▼
SALES_CLEAN
```

## Features Implemented

- Created Database and Schema
- Created Raw and Clean Tables
- Created CSV File Format
- Created Internal Stage
- Loaded CSV files using COPY INTO
- Implemented Change Data Capture (CDC) using Streams
- Automated incremental processing using Tasks
- Used MERGE for Insert and Update operations
- Demonstrated Time Travel for data recovery
- Demonstrated Zero-Copy Cloning for instant table cloning

## How to Run

1. Create the database and schema.
2. Create the raw and clean tables.
3. Create the CSV file format.
4. Create the internal stage.
5. Upload the CSV file to the stage.
6. Load the CSV into `SALES_RAW` using `COPY INTO`.
7. Create the Stream.
8. Create and resume the Task.
9. Insert new data into `SALES_RAW`.
10. Verify the data in `SALES_CLEAN`.
11. Test Time Travel and Zero-Copy Cloning.

## Learning Outcomes

This project helped me understand:

- Snowflake Architecture
- Warehouses, Databases, and Schemas
- Internal Stages
- Bulk Data Loading
- Change Data Capture (CDC)
- Task Automation
- Incremental Data Processing
- Time Travel
- Zero-Copy Cloning

## Author

**Madhurya**