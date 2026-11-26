"""
Centralized Configuration and Path Management
Provides dynamic, portable paths across the entire project.
"""
import os
import sys
from pathlib import Path
from dotenv import load_dotenv

# Base project directory (portable across any OS/machine)
BASE_DIR = Path(__file__).resolve().parent.parent

# Core subdirectories
DATA_DIR = BASE_DIR / "data"
DATA_RAW_DIR = DATA_DIR / "raw"
DATA_CACHE_DIR = DATA_DIR / "cache"
REPORTS_DIR = BASE_DIR / "reports"
SQL_DIR = BASE_DIR / "sql"
SRC_DIR = BASE_DIR / "src"

# Load environment variables
ENV_FILE = BASE_DIR / ".env"
load_dotenv(ENV_FILE)

# Database Configuration
DB_HOST = os.getenv("DB_HOST", "13.200.150.31")
DB_PORT = int(os.getenv("DB_PORT", 5432))
DB_NAME = os.getenv("DB_NAME", "geo_fence_analysis")
DB_USER = os.getenv("DB_USER", "postgres")
DB_PASSWORD = os.getenv("DB_PASSWORD", "")
DB_SCHEMA = os.getenv("DB_SCHEMA", "v3")

# API Keys
GOOGLE_API_KEY = os.getenv("GOOGLE_API_KEY", "")
GEMINI_PRO_KEY_1 = os.getenv("GEMINI_PRO_KEY_1", "")
GEMINI_PRO_KEY_2 = os.getenv("GEMINI_PRO_KEY_2", "")
GEMINI_NORMAL_KEY = os.getenv("GEMINI_NORMAL_KEY", "")

# Standard File Locations
SQLITE_CACHE_PATH = str(DATA_CACHE_DIR / "geocode_cache.db")
SOA_RAW_19NOV = str(DATA_RAW_DIR / "SOA Master Export Report-19-Nov-2026.csv")
SOA_RAW_05NOV = str(DATA_RAW_DIR / "SOA Master Export Report-05-Nov-2026.csv")
CLIENT_LAN_RAW = str(DATA_RAW_DIR / "Bucket x to NPA cases.csv")

def get_db_connection():
    """Returns a new psycopg2 database connection using configured credentials."""
    import psycopg2
    return psycopg2.connect(
        host=DB_HOST,
        port=DB_PORT,
        database=DB_NAME,
        user=DB_USER,
        password=DB_PASSWORD
    )
