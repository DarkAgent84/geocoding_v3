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

## 🚀 Pipeline Execution Sequence

You can execute the entire pipeline or individual phases using the master orchestrator (`src/main.py`):

### 1. System Health & Connection Check
Verify database connectivity, data paths, and API keys:
```bash
python src/main.py --status
```

### 2. Execute Complete Pipeline
Run all phases end-to-end automatically:
```bash
python src/main.py --all
```

### 3. Execute Individual Phases
```bash
# Phase 1: Data Ingestion into PostgreSQL
python src/main.py --phase ingest

# Phase 2: Dual-Tier Cache Geocoding & Sync
python src/main.py --phase geocode

# Phase 3: LLM Address Rectification
python src/main.py --phase rectify

# Phase 4: Geospatial Distance Calculation & 124K Audit Sync
python src/main.py --phase distance

# Phase 5: Export Client Spreadsheets & CSV Reports
python src/main.py --phase report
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
