-- 3.01 one-time Snowflake setup (#98). Run ONCE in a Snowsight worksheet as ACCOUNTADMIN.
-- Creates: a credit guard, a small warehouse, the FRAUDSTREAM database, a project role and a project user.
-- Before running: replace <choose-a-strong-password> below. Never commit the real password.

USE ROLE ACCOUNTADMIN;

-- 1. Credit guard: the trial has limited credits. Notify at 75%, stop all work at 100% of 20 credits/month.
CREATE RESOURCE MONITOR IF NOT EXISTS FRAUDSTREAM_RM
  WITH CREDIT_QUOTA = 20 FREQUENCY = MONTHLY START_TIMESTAMP = IMMEDIATELY
  TRIGGERS ON 75 PERCENT DO NOTIFY
           ON 100 PERCENT DO SUSPEND_IMMEDIATE;

-- 2. Compute: X-Small (1 credit/hour), pauses after 60 s idle, wakes up on the next query.
CREATE WAREHOUSE IF NOT EXISTS FRAUDSTREAM_WH
  WAREHOUSE_SIZE = 'XSMALL' AUTO_SUSPEND = 60 AUTO_RESUME = TRUE INITIALLY_SUSPENDED = TRUE
  RESOURCE_MONITOR = FRAUDSTREAM_RM
  COMMENT = 'fraudstream-ai: loads + dbt';

-- 3. Project role: owns the project database, nothing else (least privilege).
CREATE ROLE IF NOT EXISTS FRAUDSTREAM_ROLE COMMENT = 'fraudstream-ai pipeline';
GRANT ROLE FRAUDSTREAM_ROLE TO ROLE SYSADMIN;          -- admins can still see and fix everything
GRANT USAGE, OPERATE ON WAREHOUSE FRAUDSTREAM_WH TO ROLE FRAUDSTREAM_ROLE;

CREATE DATABASE IF NOT EXISTS FRAUDSTREAM COMMENT = 'fraudstream-ai: raw Kafka data + dbt models';
GRANT OWNERSHIP ON DATABASE FRAUDSTREAM TO ROLE FRAUDSTREAM_ROLE COPY CURRENT GRANTS;

-- 4. Project user: what the loader (laptop) logs in as. dbt in Workspaces runs as YOU with FRAUDSTREAM_ROLE.
CREATE USER IF NOT EXISTS FRAUDSTREAM_SVC
  PASSWORD = '<choose-a-strong-password>'
  DEFAULT_ROLE = FRAUDSTREAM_ROLE DEFAULT_WAREHOUSE = FRAUDSTREAM_WH DEFAULT_NAMESPACE = FRAUDSTREAM.RAW
  MUST_CHANGE_PASSWORD = FALSE
  COMMENT = 'fraudstream-ai loader';
GRANT ROLE FRAUDSTREAM_ROLE TO USER FRAUDSTREAM_SVC;
-- Quoted: a username can be stored in lower case; unquoted IDENTIFIER() would upper-case it and miss.
SET my_user = '"' || CURRENT_USER() || '"';
GRANT ROLE FRAUDSTREAM_ROLE TO USER IDENTIFIER($my_user);   -- you too, so you can run dbt in Workspaces

-- 5. Everything inside the database is created by the project role.
USE ROLE FRAUDSTREAM_ROLE;
USE WAREHOUSE FRAUDSTREAM_WH;
USE DATABASE FRAUDSTREAM;
CREATE SCHEMA IF NOT EXISTS RAW COMMENT = 'Kafka messages exactly as received (JSON), loaded by loader/';
-- dbt creates STAGING, MARTS and EVAL itself (dbt/fraudstream/dbt_project.yml).

-- Check: should list FRAUDSTREAM_WH (SUSPENDED) and schema RAW
SHOW WAREHOUSES LIKE 'FRAUDSTREAM_WH';
SHOW SCHEMAS IN DATABASE FRAUDSTREAM;
