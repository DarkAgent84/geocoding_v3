# Automated Geocoding Pipeline, LLM-Assisted Address Rectification & Geofence Audit System

[![Python 3.10+](https://img.shields.io/badge/python-3.10+-blue.svg)](https://www.python.org/downloads/)
[![PostgreSQL](https://img.shields.io/badge/database-PostgreSQL-336791.svg)](https://www.postgresql.org/)
[![Google Gemini API](https://img.shields.io/badge/AI-Google%20Gemini-8E75C4.svg)](https://ai.google.dev/)

---

## 📌 Project Overview

In retail loan recovery and collections, field recovery agents perform physical visits to borrower addresses (Current, Property, and Employment) and log check-in GPS coordinates through a mobile application. 

This project implements an end-to-end automated data engineering and geospatial audit pipeline to:
1. **Ingest & Normalize** large-scale Statement of Accounts (SOA) master dumps and field follow-up logs.
2. **Resolve & Geocode** complex, non-standardized Indian borrower addresses at scale.
3. **Intelligently Rectify Address Errors** using LLMs (Google Gemini API) to fix severe spelling errors, phonetic transliterations, and colloquial landmark descriptions.
4. **Optimize Geocoding Cost & Latency** via a dual-tier caching architecture (Local SQLite + Remote PostgreSQL cache).
5. **Audit Field Visits & Geofence Compliance** by computing geodesic (Haversine) distances between field app check-in GPS locations and official borrower geocoded addresses.

---

## 🏗️ System Architecture & Workflow

```mermaid
flowchart TD
    A["Raw SOA Master Dump (CSV)<br/>(46K+ Loans, 130+ Columns)"] --> B["PostgreSQL Ingestion<br/>(v3.soa_table_v3 / v4.soa_table_v4)"]
    C["Field Follow-Up Logs<br/>(124K+ Records with App Lat/Long)"] --> D["Follow-up Data Staging"]
    
    B --> E["Address Normalization & Extraction<br/>(Current, Property, Employment)"]
    
    E --> F{"Dual-Tier Cache Check<br/>(SQLite / PostgreSQL)"}
    F -->|Cache Hit| G["Resolved Lat/Long"]
    F -->|Cache Miss| H["Geocoding Engine (Google Geocoding API)"]
    
    H --> I{"Score Categorization"}
    I -->|Valid Coordinates| G
    I -->|INCOMPLETE_ADDRESS| J["Incomplete Flagged Pool"]
    I -->|SPELLING_MISTAKE| K["LLM Address Rectifier (Gemini Pro)"]
    I -->|DOUBLE_PINCODE| L["Pincode Disambiguation"]
    
    K -->|Rectified Address| H
    G --> M["Local SQLite & Postgres Cache Update"]
    
    M --> N["Geodesic Distance Engine<br/>(Haversine Formula)"]
    D --> N
    
    N --> O["Master Geocoded Table with Distance<br/>(v3.soa_followup_client_data_v3_geocoded_with_distance)"]
    O --> P["Audit Analytics & Portfolio Reports"]
```

---

## 📁 Repository Structure & Script Catalog

```text
GEOCODING_V3/
├── .env.example                                      # Environment variable template
├── .gitignore                                        # Git ignore rules for data, cache, and secrets
├── requirements.txt                                  # Python dependencies
├── README.md                                         # Project documentation
│
├── 📂 data/
│   ├── raw/                                          # Raw master dumps (19-Nov SOA dump, client LAN)
│   └── cache/                                        # Local SQLite persistent cache (geocode_cache.db)
│
├── 📂 reports/                                       # Generated audit reports and deliverables (CSV/Excel)
│   ├── remaining_spelling_geocoded_449.xlsx
│   ├── soa_gemini_rectified_geocoded_480.xlsx
│   └── remaining_spelling_mistakes_addresses_unpivoted.xlsx
│
├── 📂 sql/                                           # Database schemas and DDL scripts
│   └── create_soa_table_v4.sql                       # Schema definition for v4.soa_table_v4
│
└── 📂 src/                                           # Consolidated Python Pipeline
    ├── main.py                                       # Master pipeline orchestrator & CLI runner
    ├── config.py                                     # Centralized path & dynamic environment configuration
    ├── ingest.py                                     # [Phase 1] High-speed raw data ingestion & DDL
    ├── geocoding_engine.py                           # [Phase 2] Dual-tier caching & geocoding resolution
    ├── llm_rectification.py                          # [Phase 3] Gemini API address spelling rectification
    ├── audit_distance.py                             # [Phase 4] Haversine distance engine & 124K table sync
    ├── export_reports.py                             # [Phase 5] Client Excel & CSV deliverable generator
    │
    ├── geocode_soa_3_addresses_complete.py           # Core geocoding algorithms & tokenizer engine
    └── 📂 archive/                                   # Preserved historical development scripts
```

---

## ⚙️ Setup & Installation

### 1. Prerequisites
- Python 3.10+
- PostgreSQL 14+
- Google Maps Geocoding API Key
- Google Gemini API Key

### 2. Environment Setup
Clone or extract the repository, create a virtual environment, and install dependencies:

```bash
# Create and activate virtual environment
python -m venv venv
venv\Scripts\activate   # Windows
# source venv/bin/activate # Linux/macOS

# Install dependencies
pip install -r requirements.txt
```

### 3. Configure Credentials
Copy `.env.example` to `.env` and fill in your connection details:

```bash
copy .env.example .env
```

---

## 🚀 Major Commands & Quick Reference Guide

All pipeline stages can be executed either through the **Master Orchestrator CLI (`src/main.py`)** or as **Standalone Modules**.

### 1. Master Pipeline Commands

| Operational Goal | Command | Description |
| :--- | :--- | :--- |
| **System Health Check** | `python src/main.py --status` | Validates DB connection, credentials, table row counts, and data file paths. |
| **Run Complete Pipeline** | `python src/main.py --all` | Runs all 5 phases in order (Ingest $\to$ Geocode $\to$ Rectify $\to$ Distance $\to$ Report). |
| **Run Ingestion Phase** | `python src/main.py --phase ingest` | Ingests 19-Nov SOA master export into `v4.soa_table_v4`. |
| **Run Geocoding Phase** | `python src/main.py --phase geocode` | Resolves addresses via dual-tier cache and syncs SQLite to Postgres. |
| **Run Rectification Phase**| `python src/main.py --phase rectify` | Rectifies spelling errors via Gemini API and normalizes scores. |
| **Run Distance Phase** | `python src/main.py --phase distance` | Computes Haversine distance and updates all 124,167 audit rows. |
| **Run Reporting Phase** | `python src/main.py --phase report` | Generates formatted Excel deliverables (`.xlsx`) in `reports/`. |

---

### 2. Standalone Modular Commands

#### 🔹 Phase 1: Data Ingestion (`src/ingest.py`)
```bash
# Ingest 19-Nov SOA master dump (46,685 rows) into v4.soa_table_v4
python src/ingest.py --target v4

# Ingest without dropping existing tables
python src/ingest.py --target v4 --keep-existing
```

#### 🔹 Phase 2: Geocoding & Dual-Tier Caching (`src/geocoding_engine.py`)
```bash
# Rapid in-memory resolution of addresses from local cache
python src/geocoding_engine.py --mode cache

# Synchronize local SQLite cache (api_cache) into central PostgreSQL (v3.geocode_cache)
python src/geocoding_engine.py --mode sync-cache

# Run both cache resolution and Postgres cache sync
python src/geocoding_engine.py --mode all
```

#### 🔹 Phase 3: LLM Address Rectification (`src/llm_rectification.py`)
```bash
# Extract and deduplicate SPELLING_MISTAKE addresses from database
python src/llm_rectification.py --step extract

# Run multi-threaded Gemini API workers to rectify Indian address phrasing
python src/llm_rectification.py --step rectify

# Re-geocode the LLM-rectified addresses against geocoding engine
python src/llm_rectification.py --step geocode

# Standardize score category names (e.g. SYNONYM_LOW_SCORE) in PostgreSQL
python src/llm_rectification.py --step normalize

# Execute all rectification stages end-to-end
python src/llm_rectification.py --step all
```

#### 🔹 Phase 4: Geospatial Distance Engine (`src/audit_distance.py`)
```bash
# Compute Haversine distances in SQL and sync all 124,167 audit rows
python src/audit_distance.py --sync
```

#### 🔹 Phase 5: Client Spreadsheets & Reports Exporter (`src/export_reports.py`)
```bash
# Generate auto-spaced Excel workbooks (.xlsx) and CSV audit logs in reports/
python src/export_reports.py --type all
```

---

### 3. Key PostgreSQL Audit & Validation Queries

Quick reference SQL queries to inspect and verify database tables:

```sql
-- 1. Check Active Loans in the 19-Nov Dump
SELECT active_or_inactive, count(*) 
FROM v4.soa_table_v4 
GROUP BY active_or_inactive;

-- 2. Inspect Geocoding Score Category Distribution across 124K Visits
SELECT 
    current_address_score_category, 
    COUNT(*) as visit_count,
    ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER(), 2) as pct
FROM v3.soa_followup_client_data_v3_geocoded_with_distance
GROUP BY current_address_score_category
ORDER BY visit_count DESC;

-- 3. Audit Geofence Distance Discrepancies (> 5 km from borrower address)
SELECT 
    COUNT(*) as total_flagged_visits,
    COUNT(DISTINCT soa_loan_number) as unique_loans_affected
FROM v3.soa_followup_client_data_v3_geocoded_with_distance
WHERE current_followup_distance_km > 5.0;

-- 4. Reconcile Active Loans Geocoding Coverage Summary
WITH distinct_geo AS (
    SELECT 
        soa_loan_number,
        MAX(CASE WHEN current_address_lat_long IS NOT NULL AND current_address_lat_long != '' THEN current_address_lat_long END) AS current_lat_long,
        MAX(CASE WHEN property_address_lat_long IS NOT NULL AND property_address_lat_long != '' THEN property_address_lat_long END) AS property_lat_long,
        MAX(CASE WHEN employment_address_lat_long IS NOT NULL AND employment_address_lat_long != '' THEN employment_address_lat_long END) AS employment_lat_long
    FROM v3.soa_followup_client_data_v3_geocoded_with_distance
    GROUP BY soa_loan_number
)
SELECT 
    COUNT(*) AS total_active_loans,
    COUNT(CASE WHEN g.current_lat_long IS NOT NULL THEN 1 END) AS current_present,
    COUNT(CASE WHEN g.current_lat_long IS NULL THEN 1 END) AS current_not_present,
    COUNT(CASE WHEN g.property_lat_long IS NOT NULL THEN 1 END) AS property_present,
    COUNT(CASE WHEN g.property_lat_long IS NULL THEN 1 END) AS property_not_present,
    COUNT(CASE WHEN g.employment_lat_long IS NOT NULL THEN 1 END) AS employment_present,
    COUNT(CASE WHEN g.employment_lat_long IS NULL THEN 1 END) AS employment_not_present
FROM v4.soa_table_v4 v4
LEFT JOIN distinct_geo g ON v4.loan_number = g.soa_loan_number
WHERE v4.active_or_inactive = 1;
```

---

## 📊 Key Results & Impact

- **Scale Audited**: Processed **124,167 field follow-up visits** across **46,681 active loan accounts**.
- **Geocoding Hit Rate**: Achieved **~88% successful coordinate resolution** across non-standardized Indian addresses:
  - Current Address: **87.7%**
  - Property Address: **88.1%**
  - Employment Address: **85.6%**
- **LLM-Driven Rectification**: Recovered hundreds of previously unresolvable addresses with severe spelling errors and colloquial phrasing.
- **Cost & Latency Reduction**: Avoided thousands of redundant external API calls by implementing a persistent SQLite + PostgreSQL caching layer.
- **Audit Compliance**: Empowered NBFC recovery teams to verify field agent visit authenticity and detect location spoofing with millimeter GPS distance precision.
