# 🚖 Uber Real-Time & Batch Data Engineering Pipeline

> A **production-grade, end-to-end data engineering pipeline** simulating high-throughput Uber ride events — built on **Azure** and **Databricks** with real-time streaming, automated data quality controls, Change Data Capture (CDC), and metadata-driven orchestration.

<div align="center">

![Python](https://img.shields.io/badge/Python-3.12+-3776AB?style=for-the-badge&logo=python&logoColor=white)
![Azure](https://img.shields.io/badge/Azure-Event_Hubs-0072C6?style=for-the-badge&logo=microsoftazure&logoColor=white)
![Databricks](https://img.shields.io/badge/Databricks-Delta_Live_Tables-FF3621?style=for-the-badge&logo=databricks&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-0.115+-009688?style=for-the-badge&logo=fastapi&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-Medallion_Architecture-00ADD8?style=for-the-badge&logo=apachespark&logoColor=white)

</div>

---

## 📋 Table of Contents

- [Project Overview](#-project-overview)
- [Architecture Overview](#️-architecture-overview)
- [Azure Infrastructure](#-azure-infrastructure)
- [Medallion Data Pipeline](#-medallion-data-pipeline)
- [DLT Pipeline Graph](#-dlt-pipeline-graph)
- [Analytics Dashboard](#-analytics-dashboard)
- [Repository Structure](#-repository-structure)
- [Core Components](#-core-components--implementation)
- [Performance Benchmarks](#-performance-benchmarks--load-testing)
- [Getting Started](#-getting-started--local-setup)
- [Tech Stack](#-tech-stack)

---

## 🎯 Project Overview

This project simulates a **real-world ride-sharing data platform** for Uber, implementing two concurrent ingestion patterns:

| Pattern | Description |
|---|---|
| ⚡ **Real-Time Streaming** | Ride event lifecycle tracking via Azure Event Hubs (Kafka interface) |
| 📦 **Metadata-Driven Batch** | Ingestion of static mapping & dimensional datasets via ADF |

Both streams are unified through a **Medallion Architecture (Bronze → Silver → Gold)** on Databricks Delta Live Tables, producing a Star Schema data warehouse with full CDC/SCD support.

---

## 🏗️ Architecture Overview

```mermaid
flowchart TD
    classDef azure fill:#0072C6,stroke:#004B87,stroke-width:2px,color:#fff;
    classDef databricks fill:#FF3621,stroke:#B31B1B,stroke-width:2px,color:#fff;
    classDef app fill:#1a1a2e,stroke:#444,stroke-width:2px,color:#fff;

    subgraph Ingestion_Sources ["📡 Ingestion Sources"]
        direction TB
        Simulator["🔄 Live Traffic Simulator\n(Persistent AMQP Connection)"]:::app
        WebApp["🌐 FastAPI Web Server\n(Web-based Booking Request)"]:::app
        HTTP_Src["🗂️ External Config Host\n(Mapping Tables / JSON files)"]:::app
    end

    subgraph Azure_Cloud ["☁️ Azure Cloud Platform"]
        EventHub[("📨 Azure Event Hubs\n(uberevents97)")]:::azure
        ADLS[("🗄️ Azure Data Lake Storage Gen2\n(dluberproject97)")]:::azure
        ADF["⚙️ Azure Data Factory V2\n(adf-uberproject-dev97)"]:::azure
    end

    subgraph Databricks_DLT ["🔶 Databricks Lakehouse Platform"]
        BronzeRaw[("🟫 Bronze Layer\n(rides_raw / map_* Delta)")]:::databricks
        SilverStg[("⬜ Silver Staging\n(stg_rides)")]:::databricks
        SilverOBT[("⬜ Silver OBT\n(silver_obt)")]:::databricks
        GoldWarehouse[("🟨 Gold Warehouse\n(Fact & SCD Type 1/2 Dims)")]:::databricks
    end

    WebApp -->|"/book (Sync Send)"| EventHub
    Simulator -->|"(Continuous Async Stream)"| EventHub
    HTTP_Src -->|"(Metadata-Driven Copy)"| ADF
    ADF -->|"(Write Landing files)"| ADLS

    EventHub -->|"[ingest.py] Spark Streaming"| BronzeRaw
    ADLS -->|"[bronzeADLS.ipynb] Delta Bulk Loader"| BronzeRaw

    BronzeRaw -->|"[silver.py] Schema Parse & Merge"| SilverStg
    SilverStg -->|"[silver_obt.sql] 3m Watermark Join"| SilverOBT

    BronzeRaw -..->|Left Joins| SilverOBT

    SilverOBT -->|"[model.py] Auto SCD CDC Flow"| GoldWarehouse

    class EventHub,ADLS,ADF azure;
    class BronzeRaw,SilverStg,SilverOBT,GoldWarehouse databricks;
```

---

## ☁️ Azure Infrastructure

| Resource | Type | Role |
|---|---|---|
| `uberevents97` | **Azure Event Hubs** | Ingestion buffer for real-time streaming telemetry with Kafka protocol compatibility |
| `dluberproject97` | **Azure Data Lake Storage Gen2** | Unified lakehouse landing zone for stream captures and static reference tables |
| `adf-uberproject-dev97` | **Azure Data Factory V2** | Orchestration engine for the metadata-driven `HTTPtoADLS` ingestion pipeline |
| Databricks Workspace | **Databricks Lakehouse** | Spark engine running Delta Live Tables (DLT) for all streaming ETL pipelines |

### Azure Event Hubs — Live Metrics

> 861 incoming requests/messages processed with **0 server errors**, 1.31MB throughput in a single burst window.

![Azure Event Hubs Dashboard](assets/azure_event_hub.png)

---

## 🥇 Medallion Data Pipeline

The pipeline implements a strict **Bronze → Silver → Gold** lakehouse pattern:

```
     Event Hubs (Kafka Stream)           ADLS Reference Data
                 │                                │
                 ▼                                ▼
      ┌─────────────────────┐          ┌─────────────────────┐
      │    🟫 Bronze Raw    │          │   🟫 Bronze Maps    │
      │      (rides_raw)    │          │        (map_*)      │
      └──────────┬──────────┘          └──────────┬──────────┘
                 │                                │
                 ▼                                │
      ┌─────────────────────┐                     │
      │  ⬜ Silver Staging  │                     │
      │      (stg_rides)    │                     │
      └──────────┬──────────┘                     │
                 │                                │
                 └──────────────┬─────────────────┘
                                │
                                ▼
                    ┌─────────────────────┐
                    │   ⬜ Silver OBT     │
                    │    (silver_obt)     │
                    │  [3min Watermark]   │
                    └──────────┬──────────┘
                               │
                               ▼
                    ┌─────────────────────┐
                    │  🟨 Gold Warehouse  │
                    │   (Star Schema)     │
                    │  SCD Type 1 & 2     │
                    │  Fact Table CDC     │
                    └─────────────────────┘
```

### 🟫 Bronze Layer
| Script | Purpose |
|---|---|
| `ingest.py` | Kafka/Event Hubs streaming → `rides_raw` Delta table |
| `bronzeADLS.ipynb` | Bulk ingestion of `map_*.json` reference files → `uber.bronze.*` |

### ⬜ Silver Layer
| Script | Purpose |
|---|---|
| `silver.py` | JSON schema parsing + `@dp.append_flow` merging → `stg_rides` |
| `silver_obt.sql` | 3-minute watermark streaming join → `silver_obt` (One Big Table) |

### 🟨 Gold Layer
| Table | SCD Type | Description |
|---|---|---|
| `dim_passenger` | Type 1 (Overwrite) | Passenger profile dimension |
| `dim_driver` | Type 1 (Overwrite) | Driver profile & rating dimension |
| `dim_vehicle` | Type 1 (Overwrite) | Vehicle type dimension |
| `dim_payment` | Type 1 (Overwrite) | Payment method dimension |
| `dim_booking` | Type 1 (Overwrite) | Booking status dimension |
| `dim_location` | **Type 2 (History)** | City/location with full change history via `__END_AT` |
| `fact` | CDC (Upsert) | Ride metrics keyed by `ride_id`, tracks status updates |

---

## 📊 DLT Pipeline Graph

The Databricks Delta Live Tables lineage graph shows the full data flow from raw ingestion to gold-layer outputs:

![DLT Pipeline Graph](assets/dlt_pipeline_graph.png)

> **Flow**: `rides_raw` → `stg_rides` → `silver_obt` → 7 output tables (6 dimensions + 1 fact)

---

## 📈 Analytics Dashboard

### Uber Ride Analytics — Databricks Dashboard

![Databricks Analytics Dashboard](assets/databricks_dashboard.png)

**Key Insights:**
- 📍 **Revenue by City**: Chicago leads total revenue at ~$100K, followed by Philadelphia and San Jose
- 📈 **Ride Volume**: Cumulative ride count trending upward through Q1–Q2 2026, reaching ~30K total rides

### Revenue & Payment Analytics

![Revenue and Payment Analytics](assets/revenue_analytics.png)

**Key Metrics:**
- 💰 **Daily Revenue spike** on May 10, 2026 reaching ~$1M — triggered by the final simulation batch
- 🔄 **Average Surge Multiplier**: 1.08x across all rides
- 🚀 **Surge Rides Count**: 2,853 total surge-priced rides
- 💳 **Payment Distribution**: Mixed across Digital Wallet, Debit Card, Cash, and Credit Card

---

## 📂 Repository Structure

```
uber_project/
├── README.md
├── main.py
├── pyproject.toml
├── assets/                        # Screenshots & diagram images
│   ├── dlt_pipeline_graph.png
│   ├── azure_event_hub.png
│   ├── databricks_dashboard.png
│   └── revenue_analytics.png
└── Uber_Data_Engineer_Project/
    ├── requirements.txt
    ├── pyproject.toml
    ├── uv.lock
    ├── .env                        # ⚠️ Excluded from source control
    │
    ├── api.py                      # FastAPI web server & routing
    ├── connection.py               # Event Hub producer connection wrapper
    ├── data.py                     # Mock data generation & reference mappings
    ├── schemas.py                  # Pydantic schema validation (42-column RideSchema)
    ├── replay_historical_stream.py # Long-running live traffic simulator
    ├── load_test_standalone.py     # Multi-threaded standalone load test runner
    ├── load_test_locust.py         # Headless/UI Locust load test definition
    │
    ├── Code_Files/
    │   ├── Pipelines/              # Production DLT scripts
    │   │   ├── ingest.py           # Real-time Event Hub streaming ingestion
    │   │   ├── silver.py           # Bronze raw cleaning & schema parsing
    │   │   ├── silver_obt.sql      # Spark SQL streaming join (OBT creation)
    │   │   └── model.py            # Gold dimensional modeling with CDC SCD 1/2
    │   └── Notebooks/              # Iterative prototyping notebooks
    │       ├── bronzeADLS.ipynb    # Mapping files → Delta table bulk loader
    │       ├── silver_obt.ipynb    # Interactive OBT prototyping notebook
    │       └── gold.ipynb          # SCD Type 2 query pattern demos
    │
    ├── Data/                       # Local test datasets & mapping files
    └── templates/                  # Web application HTML views
        ├── home.html
        └── confirmation.html
```

---

## ⚡ Core Components & Implementation

### 1. 🗂️ Data Generator (`data.py`)
- Utilizes `Faker` to produce synthetic ride events with realistic fields
- Includes structured reference tables: cities, vehicle types, cancellation reasons, and payment methods
- Entry point: `generate_uber_ride_confirmation()`

### 2. 🛡️ Schema Quality Controls (`schemas.py`)
- **42-column `Pydantic` schema** (`RideSchema`) with strict type constraints
- Validates coordinates, primary/foreign keys, and ride metrics at the API boundary
- Prevents corrupted data from ever reaching Azure Event Hub or the Delta Lake

### 3. 🌐 FastAPI Web Server (`api.py` + `connection.py`)
- `GET /` → Renders interactive home UI (`home.html`)
- `GET /book` → Generates ride data → validates schema → dispatches to Event Hub
- Current architecture: **synchronous** connection per request (identified bottleneck)

### 4. 🔄 Live Traffic Simulator (`replay_historical_stream.py`)
- Maintains a **single persistent AMQP connection** (`EventHubProducerClient`)
- Randomized 100ms–1s delays to simulate realistic network load patterns
- Zero-duplicate, continuous data feed for Databricks streaming pipelines

### 5. ⚙️ Metadata-Driven ADF Pipeline (`HTTPtoADLS`)
```
files_array parameter (JSON String)
        │
        ▼
  [Lookup Activity] ──► Retrieve file list
        │
        ▼
  [ForEach Activity] ── @json(pipeline().parameters.files_array)
        │
        ▼  (Parallel execution, up to 20 batches)
  [Copy Data Activity] ── @item().file → ADLS sink
```

### 6. 🔶 Silver OBT — Watermark Configuration
```sql
CREATE OR REFRESH STREAMING TABLE silver_obt
AS SELECT ...
FROM STREAM(uber.bronze.stg_rides)
    WATERMARK booking_timestamp DELAY OF INTERVAL 3 MINUTES
LEFT JOIN uber.bronze.map_cities    ON ...
LEFT JOIN uber.bronze.map_vehicles  ON ...
-- + 5 more dimension joins
```

### 7. 🟨 Gold CDC Auto-Flow Pattern (`model.py`)
```python
# SCD Type 1 — Overwrite on change (Passengers, Drivers, Vehicles, etc.)
dp.create_auto_cdc_flow(
    source="dim_driver_view",
    target="dim_driver",
    keys=["driver_id"],
    stored_as_scd_type=1
)

# SCD Type 2 — Full history tracking (Locations)
dp.create_auto_cdc_flow(
    source="dim_location_view",
    target="dim_location",
    keys=["location_id"],
    sequence_by="city_updated_at",
    stored_as_scd_type=2   # __END_AT column marks inactive records
)
```

---

## 📈 Performance Benchmarks & Load Testing

### Test 1 — Standalone ThreadPool (Python)

| Metric | Result |
|---|---|
| Concurrent Workers | 50 threads |
| Total Requests | 500 |
| **Success Rate** | ✅ **100% (0 failures)** |
| Total Duration | 64.47 seconds |
| **Throughput** | **7.76 RPS** |
| Average Latency | 6.20s |
| Median Latency | 5.81s |
| 95th Percentile | 9.22s |

### Test 2 — Locust Behavioral Simulation

| Metric | Result |
|---|---|
| Concurrent Users | 50 |
| Spawn Rate | 10 users/sec |
| Duration | 30 seconds |
| Traffic Split | 75% `/book`, 25% `/` |
| **Success Rate** | ✅ **100% (0.00% failure rate)** |
| Total Requests | 328 (239 `/book` + 89 `/`) |
| **Combined Throughput** | **~11 RPS** |
| `/book` Avg Latency | ~4s (95th: 5.6s) |
| `/` Avg Latency | <1ms |

### 🔍 Bottleneck Analysis

The primary performance constraint is **synchronous `EventHubProducerClient` instantiation per request** — each request pays full TCP handshake + AMQP authentication overhead.

**Proposed Optimizations:**

| Optimization | Expected Impact |
|---|---|
| 🔗 **Singleton Connection** — One persistent client initialized at startup | Eliminates per-request connection overhead |
| ⚡ **FastAPI BackgroundTasks** — Async event dispatch decoupled from response | Projected: **100x RPS increase**, latency **< 50ms** |

---

## 🚀 Getting Started & Local Setup

### Prerequisites
- Python **3.12+**
- Azure Event Hubs Namespace with a configured Event Hub
- (Optional) Databricks workspace for running the DLT pipelines

### 1. Clone & Navigate
```bash
git clone https://github.com/<your-username>/uber_project.git
cd uber_project/Uber_Data_Engineer_Project
```

### 2. Install Dependencies
```bash
# Using pip
pip install -r requirements.txt

# Using uv (recommended — faster)
uv pip install -r requirements.txt
```

### 3. Configure Environment Variables
Create `.env` in the `Uber_Data_Engineer_Project/` directory:
```env
CONNECTION_STRING="Endpoint=sb://<your-namespace>.servicebus.windows.net/;SharedAccessKeyName=<key-name>;SharedAccessKey=<key-value>"
EVENT_HUBNAME="uberevents97"
```

### 4. Run the Web Application
```bash
python api.py
```
Open `http://localhost:8000` → Click **Request Ride** to stream synthetic events to Azure Event Hub.

### 5. Run the Live Traffic Simulator
```bash
python replay_historical_stream.py
```
Continuously feeds the Databricks streaming DLT pipelines without manual interaction.

### 6. Run Load Tests
```bash
# Standalone multi-threaded test (50 workers, 500 requests)
python load_test_standalone.py

# Locust behavioral test (50 users, 30s)
locust -f load_test_locust.py --headless -u 50 -r 10 --run-time 30s --host http://localhost:8000
```

---

## 🛠️ Tech Stack

| Category | Technology |
|---|---|
| **Language** | Python 3.12 |
| **Web Framework** | FastAPI + Uvicorn |
| **Data Validation** | Pydantic v2 |
| **Fake Data** | Faker |
| **Streaming Ingestion** | Azure Event Hubs (Kafka protocol) |
| **Batch Ingestion** | Azure Data Factory V2 |
| **Data Lake** | Azure Data Lake Storage Gen2 |
| **Processing Engine** | Apache Spark (Databricks) |
| **Pipeline Orchestration** | Databricks Delta Live Tables (DLT) |
| **Storage Format** | Delta Lake (ACID transactions) |
| **Data Architecture** | Medallion (Bronze / Silver / Gold) |
| **CDC Pattern** | SCD Type 1 & Type 2 via `create_auto_cdc_flow()` |
| **Load Testing** | Locust + custom ThreadPoolExecutor |
| **Package Manager** | uv |

---

<div align="center">

**Built using Azure + Databricks + Python**

</div>
