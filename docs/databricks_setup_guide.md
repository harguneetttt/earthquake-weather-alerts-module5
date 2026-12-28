# Beginner's Guide: Creating a Free Databricks Account & Running This Pipeline

You do **not** need a credit card, AWS account, Azure subscription, or GCP project to run this project on Databricks.

> **Important Note (2025/2026):** Databricks retired the older *Community Edition* and replaced it with **Databricks Free Edition** — a modern, serverless-only environment that includes **Unity Catalog**, **Delta Lake**, **PySpark Notebooks**, **SQL Editor**, **AI/BI Dashboards**, and **Workflows/Jobs**.

---

## Step 1: Create Your Databricks Free Edition Account

1. Open your browser and go to the official Databricks Free Edition page:
   - Search for **"Databricks Free Edition sign up"** or visit [https://www.databricks.com/learn/free-edition](https://www.databricks.com/learn/free-edition) (or `https://signup.databricks.com/` and select the **Free Edition** option — **not** the 14-day Enterprise Trial, which asks for a cloud provider).
2. Sign up using your personal email or **Continue with Google / Microsoft**.
3. Verify your email if prompted.
4. Wait ~1–2 minutes while Databricks automatically provisions your **serverless workspace**. Once it opens, you are on the Databricks Home screen!

---

## Step 2: Upload the 3 Medallion Notebooks

In the left sidebar of your Databricks workspace:

1. Click **Workspace** → **Users** → `<your-email>`.
2. Right-click inside your folder → **Create** → **Folder** → name it `earthquake-weather-platform`.
3. Inside `earthquake-weather-platform`, click the **⋮** menu (or **Import**) and upload these three files from your local repo (`src/databricks/`):
   - [01_bronze_ingest.py](file:///Users/harguneet/Module5/src/databricks/01_bronze_ingest.py)
   - [02_silver_transform.py](file:///Users/harguneet/Module5/src/databricks/02_silver_transform.py)
   - [03_gold_star_schema.py](file:///Users/harguneet/Module5/src/databricks/03_gold_star_schema.py)
   - *(Databricks automatically recognizes `# Databricks notebook source` and splits them into cells!)*

---

## Step 3: Run the Pipeline Interactively (Bronze → Silver → Gold)

Because Databricks Free Edition uses **Serverless Compute**, you don't need to create or start a cluster manually!

1. Open **`01_bronze_ingest`**:
   - At the top-right, make sure **Serverless** is selected in the compute dropdown.
   - Check the widget parameters at the top (defaults work out of the box):
     - `catalog_name`: `workspace`
     - `schema_name`: `earthquake_weather`
     - `ingest_mode`: `live_api` *(fetches fresh USGS + Open-Meteo data directly!)*
     - `usgs_feed`: `all_day`
     - `max_weather_lookups`: `50`
   - Click **Run all**.
   - *(Optional)* Want to use your local `landing_zone/sample_earthquake_weather.json` instead of live APIs?
     - First run `01_bronze_ingest` once (or run `CREATE VOLUME IF NOT EXISTS workspace.earthquake_weather.landing_zone` in SQL Editor), then go to **Catalog** → `workspace` → `earthquake_weather` → **Volumes** → `landing_zone` → **Upload to this volume**, upload `sample_earthquake_weather.json`, switch `ingest_mode` to `landing_volume`, and click **Run all**.
2. Open **`02_silver_transform`** → ensure **Serverless** is selected → click **Run all**.
   - Verify in the output how many rows merged into `silver_earthquake_weather` and confirm `quarantined=0 rows`.
3. Open **`03_gold_star_schema`** → ensure **Serverless** is selected → click **Run all**.
   - Inspect the `gold_regional_hazard_summary` preview table at the bottom!

---

## Step 4: Inspect Your Delta Tables in Unity Catalog

1. Click **Catalog** in the left sidebar.
2. Expand **`workspace`** → **`earthquake_weather`**.
3. You will see all Medallion tables created and governed by Unity Catalog:
   - **Bronze:** `bronze_earthquake_weather_raw`
   - **Silver:** `silver_earthquake_weather`, `silver_quarantine_events`
   - **Gold Star Schema:** `dim_date`, `dim_location`, `dim_seismic_network`, `dim_weather_condition`, `dim_alert_tier`, `fact_earthquake_weather_alerts`, `gold_regional_hazard_summary`

---

## Step 5: Build Your Dashboard in Databricks SQL

1. Click **SQL Editor** in the left sidebar.
2. Select your schema at the top (`workspace` / `earthquake_weather`).
3. Copy and run the queries from [analytics_queries.sql](file:///Users/harguneet/Module5/sql/analytics_queries.sql).
4. Click **Dashboards** in the left sidebar → **Create dashboard**:
   - Add **KPI Counter** tiles (Total Earthquakes, Max Magnitude, Tsunami Alerts, Severe Weather Co-occurrences).
   - Add a **Map / Scatter Geo** visualization using `dim_location.latitude`, `dim_location.longitude`, sized by `magnitude` and colored by `compound_risk_score`.
   - Add a **Bar Chart** of `gold_regional_hazard_summary` by `region_group`.
   - Add a **Table** of the Top 10 Highest Compound-Risk Events.

---

## Step 6: Automate the Entire Pipeline with Databricks Jobs (Workflows)

1. Click **Jobs & Pipelines** (or **Workflows**) in the left sidebar → **Create Job**.
2. Name the job: `Earthquake & Weather Alerts - Medallion Pipeline`.
3. Add 3 Notebook tasks in order (matching [databricks_job.json](file:///Users/harguneet/Module5/src/databricks/databricks_job.json)):
   - **Task 1:** `01_bronze_ingest` (Notebook: `/Users/<your-email>/earthquake-weather-platform/01_bronze_ingest`, Compute: Serverless)
   - **Task 2:** `02_silver_transform` (Depends on: `01_bronze_ingest`, Compute: Serverless)
   - **Task 3:** `03_gold_star_schema` (Depends on: `02_silver_transform`, Compute: Serverless)
4. On the right panel under **Schedules & Triggers**, click **Add trigger** → **Scheduled** → set to **Every 1 hour** (or Daily).
5. Click **Run now** to test end-to-end automated execution!

