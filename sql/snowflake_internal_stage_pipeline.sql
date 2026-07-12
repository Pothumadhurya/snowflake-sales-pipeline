/******************************************************************************************
 Project Name : Snowflake Sales Data Pipeline (Internal Stage)
 Description  : End-to-End ELT Pipeline using Snowflake Internal Stage, Streams, Tasks,
                Time Travel and Zero-Copy Cloning.

 Pipeline Flow:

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

******************************************************************************************/

/******************************************************************************************
 STEP 1 : Create Database
 Description:
 Creates a new database to store all project objects.
******************************************************************************************/

CREATE DATABASE ECOMMERCE_DEMO;

SHOW DATABASES;

USE DATABASE ECOMMERCE_DEMO;

SELECT CURRENT_DATABASE();


/******************************************************************************************
 STEP 2 : Create Schema
 Description:
 Creates a schema inside the database to organize project tables and objects.
******************************************************************************************/

CREATE SCHEMA RAW;

USE SCHEMA RAW;

SELECT CURRENT_SCHEMA();

SELECT
CURRENT_DATABASE(),
CURRENT_SCHEMA(),
CURRENT_WAREHOUSE();


/******************************************************************************************
 STEP 3 : Create Raw Table
 Description:
 SALES_RAW acts as the landing table.
 Raw CSV data is loaded into this table without any transformation.
******************************************************************************************/

CREATE TABLE SALES_RAW(
DATE_TEXT STRING,
SALES_TEXT STRING
);

SHOW TABLES;

DESC TABLE SALES_RAW;

SELECT * FROM SALES_RAW;


/******************************************************************************************
 STEP 4 : Perform Basic DML Operations
 Description:
 Demonstrates INSERT, UPDATE and DELETE operations on the RAW table.
******************************************************************************************/

INSERT INTO SALES_RAW VALUES('2025-12-05','4000');

UPDATE SALES_RAW
SET SALES_TEXT='4500'
WHERE DATE_TEXT='2025-12-05';

DELETE FROM SALES_RAW
WHERE DATE_TEXT='2025-12-05';


/******************************************************************************************
 STEP 5 : Create File Format
 Description:
 Defines how Snowflake should read the CSV file.

 TYPE                        -> CSV file
 FIELD_DELIMITER             -> Comma separated values
 SKIP_HEADER                 -> Ignore first row
 NULL_IF                     -> Treat NULL values correctly
******************************************************************************************/

CREATE OR REPLACE FILE FORMAT SALES_CSV_FORMAT

TYPE='CSV'
FIELD_OPTIONALLY_ENCLOSED_BY='"'
FIELD_DELIMITER=','
SKIP_HEADER=1
NULL_IF=('NULL','null','');

SHOW FILE FORMATS;

DESC FILE FORMAT SALES_CSV_FORMAT;


/******************************************************************************************
 STEP 6 : Create Internal Stage
 Description:
 Internal Stage is temporary storage inside Snowflake where files are uploaded
 before loading them into database tables.
******************************************************************************************/

CREATE STAGE SALES_STAGE;

SHOW STAGES;

DESC STAGE SALES_STAGE;

LIST @SALES_STAGE;


/******************************************************************************************
 STEP 7 : Load CSV File into RAW Table
 Description:
 COPY INTO loads data from Internal Stage into SALES_RAW table.
******************************************************************************************/

COPY INTO SALES_RAW

FROM @SALES_STAGE

FILE_FORMAT=(FORMAT_NAME=SALES_CSV_FORMAT);

SELECT * FROM SALES_RAW;


/******************************************************************************************
 STEP 8 : Create Stream (Change Data Capture)
 Description:
 Stream tracks INSERT, UPDATE and DELETE operations performed on SALES_RAW.
 Only changed records will be processed instead of scanning the entire table.
******************************************************************************************/

CREATE STREAM SALES_STREAM

ON TABLE SALES_RAW;

SHOW STREAMS;

SELECT * FROM SALES_STREAM;


/******************************************************************************************
 STEP 9 : Create Clean Table
 Description:
 SALES_CLEAN stores transformed business-ready data.
******************************************************************************************/

CREATE TABLE SALES_CLEAN(

SALE_DATE DATE,

SALE_AMOUNT NUMBER

);

SELECT * FROM SALES_CLEAN;


/******************************************************************************************
 STEP 10 : Create Task
 Description:
 Task automatically executes every one minute.

 It reads changed records from SALES_STREAM,
 transforms the data,
 and MERGEs it into SALES_CLEAN.
******************************************************************************************/

CREATE TASK SALES_MERGE_TASK

WAREHOUSE=COMPUTE_WH

SCHEDULE='1 MINUTE'

AS

MERGE INTO SALES_CLEAN TGT

USING
(
SELECT

CAST(DATE_TEXT AS DATE) SALE_DATE,

CAST(SALES_TEXT AS NUMBER) SALE_AMOUNT,

METADATA$ACTION ACTION

FROM SALES_STREAM

) SRC

ON TGT.SALE_DATE=SRC.SALE_DATE

WHEN MATCHED

AND SRC.ACTION='DELETE'

THEN DELETE

WHEN MATCHED

AND SRC.ACTION='INSERT'

THEN UPDATE

SET SALE_AMOUNT=SRC.SALE_AMOUNT

WHEN NOT MATCHED

AND SRC.ACTION='INSERT'

THEN

INSERT(

SALE_DATE,

SALE_AMOUNT

)

VALUES(

SRC.SALE_DATE,

SRC.SALE_AMOUNT

);


/******************************************************************************************
 STEP 11 : Resume Task
 Description:
 Newly created Tasks remain suspended.
 RESUME starts automatic execution.
******************************************************************************************/

ALTER TASK SALES_MERGE_TASK

RESUME;

SHOW TASKS;


/******************************************************************************************
 STEP 12 : Test Pipeline
 Description:
 Insert new record into RAW table.

 Stream captures the change.

 Task automatically moves data into SALES_CLEAN.
******************************************************************************************/

INSERT INTO SALES_RAW

VALUES('2025-12-10','8000');

SELECT * FROM SALES_CLEAN;


/******************************************************************************************
 STEP 13 : Time Travel Demonstration
 Description:
 Insert sample data and delete one record.
******************************************************************************************/

INSERT INTO SALES_CLEAN

VALUES

('2025-12-01',1000),

('2025-12-02',2000),

('2025-12-03',3000);

DELETE

FROM SALES_CLEAN

WHERE SALE_DATE='2025-12-02';


/******************************************************************************************
 STEP 14 : Query Historical Data
 Description:
 View table data from 60 seconds in the past using Time Travel.
******************************************************************************************/

SELECT *

FROM SALES_CLEAN

AT(OFFSET => -60);


/******************************************************************************************
 STEP 15 : Find Query ID
 Description:
 Retrieve Query History to identify the DELETE statement Query ID.
 Replace YOUR_QUERY_ID in the next step.
******************************************************************************************/

SELECT *

FROM TABLE(INFORMATION_SCHEMA.QUERY_HISTORY())

ORDER BY START_TIME DESC;


/******************************************************************************************
 STEP 16 : Restore Deleted Data
 Description:
 Restore table before DELETE using Time Travel and Zero-Copy Clone.

 NOTE:
 Replace YOUR_QUERY_ID with the DELETE Query ID obtained from QUERY_HISTORY.
******************************************************************************************/

CREATE TABLE SALES_CLEAN_RESTORE

CLONE SALES_CLEAN

BEFORE(STATEMENT=>'YOUR_QUERY_ID');

SELECT *

FROM SALES_CLEAN_RESTORE;


/******************************************************************************************
 STEP 17 : Zero-Copy Clone Demonstration
 Description:
 Update original table.

 Compare SALES_CLEAN and SALES_CLEAN_RESTORE
 to understand Copy-on-Write behavior.
******************************************************************************************/

UPDATE SALES_CLEAN

SET SALE_AMOUNT=9000

WHERE SALE_DATE='2025-12-01';

SELECT * FROM SALES_CLEAN;


/******************************************************************************************
 END OF PROJECT

 Concepts Covered:

  Database
  Schema
  Raw Table
  Clean Table
  DML Operations
  File Format
  Internal Stage
  COPY INTO
  Streams
  Tasks
  MERGE
  Time Travel
  Zero-Copy Cloning


******************************************************************************************/