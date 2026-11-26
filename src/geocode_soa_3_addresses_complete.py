#!/usr/bin/env python3
"""
Multi-Address Geocoding & Validation Pipeline for SOA / Follow-up tables.
(COMPLETE single-file edition: the geocoding engine and the PostgreSQL runner in one file)

Default input table: <schema>.soa_followup_client_data_v3_short.
Addresses validated, scored and geocoded per loan:
    soa_current_address_of_the_customer, soa_employment_address, soa_property_address,
    follow_selected_address, follow_new_address
(override with --address-columns a,b,c).

Results go to:
  1. Normalized Table: <schema>.<output_table> (1 row per loan + address column, default: <input_table>_addresses_geocoded)
  2. Pivoted Comparison View: <schema>.vw_<output_table>_comparison (flattened 1 row per loan with all 5 address scores side-by-side)

Features:
  - Multi-address processing per loan with smart loan id auto-detection (COALESCE).
  - Recency ordering via --order-by: ensures the latest non-blank address per loan is used.
  - Safe view generation: CREATE OR REPLACE; only if the columns changed is the view dropped (never with CASCADE).
  - Schema guard: detects and blocks collision with wide-format tables.
  - Dual CLI dispatch: 'python geocode_soa_3_addresses_complete.py csv ...' dispatches to engine's CSV mode.

Usage:
  python geocode_soa_3_addresses_complete.py --dry-run
  python geocode_soa_3_addresses_complete.py --no-api --limit 10 --order-by follow_id
  python geocode_soa_3_addresses_complete.py --limit 50 --order-by follow_id --workers 4 --max-qps 10
  python geocode_soa_3_addresses_complete.py csv --input in.csv --output out.csv

Requires: pip install psycopg2-binary python-dotenv pandas requests
Environment (.env is read automatically): DB_HOST DB_PORT DB_NAME DB_USER DB_PASSWORD DB_SCHEMA GOOGLE_API_KEY
Optional switches: GEO_NAMED_PLACE_RETRY=0 (Stage 5b), GEO_SIMPLIFIED_RETRY=0 (Stage 5c),
                   GEO_SPELLING_ALLOWLIST="word1,word2" (or a spelling_allowlist.txt file) = words never flagged as typos
The engine's own long description (stages, score bands, options) is kept in ENGINE_DOC below.
"""
from __future__ import annotations

from functools import lru_cache

import argparse
import csv
import difflib
import functools
import json
import math
import os
import random
import re
import signal
import sqlite3
import sys
import threading
import time
import traceback
import unicodedata
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime

import pandas as pd
import requests

SCRIPT_VERSION = "2.3"

# --------------------------------------------------------------------------
# Configuration
# --------------------------------------------------------------------------
API_KEY_ENV = "GOOGLE_API_KEY"
GEOCODING_URL = "https://maps.googleapis.com/maps/api/geocode/json"
PLACES_TEXT_SEARCH_URL = "https://maps.googleapis.com/maps/api/place/textsearch/json"

def _resolve_input_path(filename: str = "GEOCODING.csv") -> str:
    for c in [filename, os.path.join("data", "input", filename),
              os.path.join(os.path.dirname(__file__), "..", "data", "input", filename),
              os.path.join(os.path.dirname(__file__), "..", filename)]:
        if os.path.isfile(c):
            return os.path.abspath(c)
    return filename

def _resolve_output_path(filename: str = "GEOCODING_processed.csv") -> str:
    for d in ["data/output", os.path.join(os.path.dirname(__file__), "..", "data", "output")]:
        if os.path.isdir(d):
            return os.path.abspath(os.path.join(d, filename))
    return filename

def _resolve_cache_db(filename: str = "geocode_cache.db") -> str:
    for d in ["data/cache", os.path.join(os.path.dirname(__file__), "..", "data", "cache")]:
        if os.path.isdir(d):
            return os.path.abspath(os.path.join(d, filename))
    return filename

DEFAULT_INPUT_CSV = _resolve_input_path("GEOCODING.csv")
DEFAULT_OUTPUT_CSV = _resolve_output_path("GEOCODING_processed.csv")
DEFAULT_CACHE_DB = _resolve_cache_db("geocode_cache.db")
# Google's terms limit how long geocoded coordinates may be cached (30 days at the time of
# writing - check your own agreement).  Cache rows older than this are ignored.  0 = never expire.
DEFAULT_CACHE_MAX_AGE_DAYS = 30

# Network behaviour
CONNECT_TIMEOUT_S = 5
READ_TIMEOUT_S = 15
MAX_RETRIES = 4
BACKOFF_BASE_S = 1.0
BACKOFF_MAX_S = 30.0
MAX_CONSECUTIVE_ERRORS = 5          # back-to-back rows lost to API trouble -> stop the run
MAX_CONSECUTIVE_INTERNAL_ERRORS = 10
DEFAULT_WORKERS = 4                 # addresses processed at the same time (--workers)
DEFAULT_MAX_QPS = 10.0              # combined Google requests per second across all workers (0 = no limit)
MAX_ADDRESS_CHARS = 300

# Scores
SCORE_ROOFTOP = 100
SCORE_POI_PREMISE_BASE = 90         # POI that is the address itself (90-99)
SCORE_POI_MAX = 99
SCORE_LANDMARK_MIN = 60
SCORE_LANDMARK_MAX = 70
SCORE_LANDMARK = 70                 # POI the address is "near / opposite / behind" (60-70)
SCORE_SYNONYM_MIN, SCORE_SYNONYM_MAX = 60, 70  # Synonym & short form normalization band (60-70)
SCORE_PARTIAL = 50
SCORE_INTERPOLATED = 45
SCORE_STREET = 35                   # Street-level geocode
SCORE_AREA_LEVEL = 10               # internal ranking value for area-level results (never the reported score)
SCORE_INCOMPLETE = 10               # Post-API incomplete / unresolved fallback
SCORE_LOW_CONFIDENCE = 31           # reported score for a COMPLETE address with only an area-level / untrusted result
SCORE_SPELLING_MIN, SCORE_SPELLING_MAX = 21, 30   # Spelling mistake on non-noun word (21-30, No-API)
SCORE_LANDMARK_FUZZY = SCORE_SPELLING_MIN         # misspelled name, but only as a "near X" landmark
SCORE_DOUBLE_PIN_MIN, SCORE_DOUBLE_PIN_MAX = 11, 20   # address contains two or more different pincodes (11-20, No-API)
SCORE_INCOMPLETE_MIN, SCORE_INCOMPLETE_MAX = 0, 10    # Stage 1 incomplete address pre-API score band (<= 10, No-API)

# Stage 1 subcategory scores (0-10, strictly <= 10)
INCOMPLETE_SUBCAT_SCORES = {
    "EMPTY_OR_INVALID": 0,
    "ALL_CRITERIA_FAILED": 1,
    "MISSING_PIN_AND_TOO_SHORT": 3,
    "MISSING_PIN_AND_FEW_WORDS": 4,
    "TOO_SHORT_AND_FEW_WORDS": 5,
    "ADDRESS_TOO_SHORT": 6,
    "TOO_FEW_WORDS": 7,
    "MISSING_PINCODE": 8,
}

# Name matching
SPELLING_SIMILARITY_MIN = 0.80      # mean word similarity needed for a "spelling mistake" match
SINGLE_WORD_SPELLING_MIN = 0.90     # stricter when only one distinctive word is available
MIN_TOKEN_SIMILARITY = 0.70         # every distinctive word must be at least this close

# Stage 3: Offline Spelling Validation Configuration (No-API)
SPELLING_ERROR_THRESHOLD = 0.82     # Ratio >= 0.82 to known name classified as SPELLING_ERROR
SPELLING_UNCERTAIN_MIN = 0.75       # Ratio in [0.75, 0.82) classified as SPELLING_UNCERTAIN
SPELLING_ERROR_POLICY = os.environ.get("GEO_SPELLING_POLICY", "STOP")       # "STOP": No-API call, stop at Stage 3 with score 21-30
SPELLING_UNCERTAIN_POLICY = os.environ.get("GEO_SPELLING_UNCERTAIN_POLICY", "STOP")  # "STOP": halts without API call

# Incomplete address detection: EXACTLY these 3 constraints (Stage 1) and nothing else
MIN_ADDRESS_CHARS = 40              # Constraint 1: total length must be >= this many characters
MIN_MAJOR_WORDS = 3                 # Constraint 2: at least this many major words (fewer fails)
# Constraint 3: a 6-digit numeric pincode must be present - see _pincodes() ([1-9]\d{5})
STOPWORDS = {
    "the", "of", "and", "in", "at", "to", "for", "from",
    "near", "nr", "opp", "opposite", "behind", "beside",
}

# Geometry
PRECISE_GEOCODE_TYPES = {"ROOFTOP", "RANGE_INTERPOLATED"}
FAR_LIMIT_M = {"ROOFTOP": 10_000, "RANGE_INTERPOLATED": 10_000,
               "GEOMETRIC_CENTER": 15_000, "APPROXIMATE": 25_000}
FAR_DEFAULT_M = 25_000              # a POI farther than this from a trusted geocode is a different place
BIAS_RADIUS_M = {"ROOFTOP": 5_000, "RANGE_INTERPOLATED": 5_000,
                 "GEOMETRIC_CENTER": 10_000, "APPROXIMATE": 20_000}
BIAS_DEFAULT_M = 20_000
AGREE_M = 300                       # POI this close to the geocode gets a bonus
CORROBORATE_M = 300                 # any Places result this close to the geocode supports the geocode
DISAGREE_CAP_M = 2_000              # POI this far from a verified precise geocode is capped
MAX_PLACES_CANDIDATES = 5

# --------------------------------------------------------------------------
# Output
# --------------------------------------------------------------------------
OUTPUT_COLUMNS = [
    "input_row", "soa_loan_no", "address_column", "original_address", "sanitized_address",
    "normalized_address",
    "address_length", "major_word_count", "pincode_list", "pincode_count",
    "address_completeness_status", "address_issue_category",
    "spelling_error_detected", "suspected_misspelled_words", "suggested_spelling_corrections",
    "synonym_normalization_applied", "normalized_terms",
    "processing_stage", "confidence_score", "match_classification", "score_category",
    "geocoding_api_called", "places_api_called",
    "latitude", "longitude", "geocode_status", "source_api", "derivation_type",
    "location_type", "geocode_location_type", "distance_between_apis_m",
    "name_match_ratio", "place_name", "place_types",
    "recommended_geofence_radius_m",
    "geocode_formatted_address", "address_verification", "flags", "review_needed",
    "remarks", "script_version",
]
ERROR_DERIVATION = "PROCESSING_ERROR"

# Flags that mean "a human should look at this row"
REVIEW_FLAGS = {"GEOCODE_UNVERIFIED", "PIN_MISMATCH", "PIN_MISMATCH_CORROBORATED",
                "POI_PIN_MISMATCH", "POI_GEOCODE_DISAGREE", "DOUBLE_PINCODE", "MULTIPLE_PINCODES",
                "CONFLICTING_PINCODES", "ADDRESS_TRUNCATED", "INCOMPLETE_ADDRESS",
                "MISSING_PINCODE", "TOO_FEW_WORDS", "ADDRESS_TOO_SHORT", "SPELLING_ERROR",
                "SPELLING_UNCERTAIN", ERROR_DERIVATION}


class ApiAbort(Exception):
    """The run must stop (bad key, quota exhausted, budget reached, repeated failures)."""


class TransientApiError(Exception):
    """An API call kept failing (network / rate limit); the row should be retried later."""


class CacheMiss(Exception):
    """--cache-only and the answer is not in the cache."""


class LockError(Exception):
    """Another run holds the output file."""


# --------------------------------------------------------------------------
# Text helpers
# --------------------------------------------------------------------------
def _normalize(text) -> str:
    """Lowercase, replace punctuation with spaces, collapse whitespace."""
    t = unicodedata.normalize("NFKC", str(text)).lower().replace("_", " ")
    return " ".join(re.sub(r"[^\w\s]", " ", t).split())


_ABBREVIATIONS = {"dist": "district", "soc": "society", "govt": "government",
                  "hosp": "hospital", "apt": "apartment", "bldg": "building"}


def _expand(text) -> str:
    """Normalize and expand common abbreviations so 'CO OP BANK' == 'Co-operative Bank'."""
    n = _normalize(text)
    n = re.sub(r"\bco ?op(?:erative)?\b", "co operative", n)
    return " ".join(_ABBREVIATIONS.get(t, t) for t in n.split())


@functools.lru_cache(maxsize=200_000)
def _sim(a: str, b: str) -> float:
    if a == b:
        return 1.0
    return difflib.SequenceMatcher(None, a, b).ratio()


def _fuzzy_in(token: str, tokens, threshold: float = 0.85) -> bool:
    return any(_sim(token, t) >= threshold for t in tokens)


def _pincodes(text) -> set:
    """All 6-digit Indian pincodes in `text`."""
    return set(re.findall(r"(?<!\d)[1-9]\d{5}(?!\d)", str(text)))


def get_major_words(text: str) -> list:
    """
    Extract major words from an address:
    tokens >= 3 characters, containing at least one letter, not purely numeric, and not in STOPWORDS.
    """
    cleaned = re.sub(r"[^\w\s]", " ", str(text)).replace("_", " ")
    return [
        t for t in cleaned.split()
        if len(t) >= 3 and any(c.isalpha() for c in t) and t.lower() not in STOPWORDS
    ]


def check_address_completeness(address: str, min_len: int = MIN_ADDRESS_CHARS, min_words: int = MIN_MAJOR_WORDS):
    """
    Incomplete address detection based strictly on 3 constraints:
      1. Total length of address >= min_len (default 40 characters)
      2. Total at least 3 major words (>= 3, i.e. < 3 fails)
      3. Pincode present and 6 numeric digits ([1-9]\\d{5})

    Deep categorization subcategories:
      - MISSING_PINCODE: only missing 6-digit pincode
      - TOO_FEW_WORDS: only too few major words (< 3)
      - ADDRESS_TOO_SHORT: only length below min_len
      - TOO_SHORT_AND_FEW_WORDS: both too short and too few words
      - MISSING_PIN_AND_FEW_WORDS: missing pincode and too few words
      - MISSING_PIN_AND_TOO_SHORT: missing pincode and too short
      - ALL_CRITERIA_FAILED: failed all 3 criteria

    Returns:
      (is_incomplete: bool, subcategory: str, fails: list[str], major_words: list[str], pins: set[str])
    """
    s = str(address or "").strip()
    length = len(s)
    major_words = get_major_words(s)
    pins = _pincodes(s)

    fails = []
    if length < min_len:
        fails.append("ADDRESS_TOO_SHORT")
    if len(major_words) < min_words:
        fails.append("TOO_FEW_WORDS")
    if not pins:
        fails.append("MISSING_PINCODE")

    if not fails:
        return False, "COMPLETE", [], major_words, pins

    fail_set = set(fails)
    if len(fails) == 3:
        subcat = "ALL_CRITERIA_FAILED"
    elif fail_set == {"ADDRESS_TOO_SHORT", "TOO_FEW_WORDS"}:
        subcat = "TOO_SHORT_AND_FEW_WORDS"
    elif fail_set == {"MISSING_PINCODE", "TOO_FEW_WORDS"}:
        subcat = "MISSING_PIN_AND_FEW_WORDS"
    elif fail_set == {"MISSING_PINCODE", "ADDRESS_TOO_SHORT"}:
        subcat = "MISSING_PIN_AND_TOO_SHORT"
    elif fails == ["MISSING_PINCODE"]:
        subcat = "MISSING_PINCODE"
    elif fails == ["TOO_FEW_WORDS"]:
        subcat = "TOO_FEW_WORDS"
    elif fails == ["ADDRESS_TOO_SHORT"]:
        subcat = "ADDRESS_TOO_SHORT"
    else:
        subcat = "_".join(fails)

    return True, subcat, fails, major_words, pins


def haversine_m(lat1, lng1, lat2, lng2) -> float:
    r = 6371000.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dphi = p2 - p1
    dlmb = math.radians(lng2 - lng1)
    a = math.sin(dphi / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dlmb / 2) ** 2
    return 2 * r * math.asin(min(1.0, math.sqrt(a)))


def geofence_for_score(score):
    """Lower confidence -> larger geofence radius (metres) aligned with the 6 confidence tiers."""
    if score is None or score <= 0:
        return None
    if score >= 100:
        return 50       # Tier 6: EXACT MATCH 100
    if score >= 90:
        return 100      # Tier 5: POI Match 90-99
    if score >= 60:
        return 250      # Tier 4: Synonyms & Short forms 60-70
    if score >= 21:
        return 1000     # Tier 3: Spelling Mistake 21-30 (No-API)
    if score >= 11:
        return 1500     # Tier 2: Double Pincode 11-20 (No-API)
    return 2000         # Tier 1: Incomplete Address <= 10 (No-API)


# --------------------------------------------------------------------------
# Address cleaning
# --------------------------------------------------------------------------
def _dedupe_repeats(text: str) -> str:
    """Remove a multi-word phrase that is immediately repeated ('X Y X Y' -> 'X Y')."""
    toks = text.split()
    changed = True
    while changed:
        changed = False
        for n in range(min(8, len(toks) // 2), 1, -1):
            for i in range(0, len(toks) - 2 * n + 1):
                a = [_normalize(t) for t in toks[i:i + n]]
                b = [_normalize(t) for t in toks[i + n:i + 2 * n]]
                if a == b and all(a) and any(ch.isalpha() for ch in "".join(a)):
                    del toks[i + n:i + 2 * n]
                    changed = True
                    break
            if changed:
                break
    return " ".join(toks)


def sanitize_address(addr):
    """Clean an address for geocoding. Returns (sanitized_or_None, flags)."""
    flags: list = []
    if addr is None or (isinstance(addr, float) and math.isnan(addr)):
        return None, flags
    s = unicodedata.normalize("NFKC", str(addr)[:MAX_ADDRESS_CHARS * 4])   # bound work on junk cells
    s = re.sub(r"[\x00-\x1f\x7f]", " ", s)

    # Existing lat/long text, coordinate pairs
    s = re.sub(r"\bLat(?:itude)?\b\s*[:=]?\s*-?[\d.]+", "", s, flags=re.IGNORECASE)
    s = re.sub(r"\bLong(?:itude)?\b\s*[:=]?\s*-?[\d.]+", "", s, flags=re.IGNORECASE)
    s = re.sub(r"-?\d{1,3}\.\d{4,}\s*,\s*-?\d{1,3}\.\d{4,}", "", s)
    # Dates and times, "Retake Original" artifacts (whole words only)
    s = re.sub(r"\b\d{2}/\d{2}/(?:\d{4}|\d{2})\b", "", s)
    s = re.sub(r"\b\d{2}:\d{2}:\d{2}\b", "", s)
    s = re.sub(r"\bRetake\b", "", s, flags=re.IGNORECASE)
    s = re.sub(r"\bOriginal\b", "", s, flags=re.IGNORECASE)
    # Leading punctuation; a lone "0" only when it is a stray token ("012 Main Rd" survives)
    s = re.sub(r"^(?:[\s\-\.\,\#\+]|0(?=[\s,]))+", "", s)
    # A "NO" / "NO." with no number after it ("NO, MADAPATTANA") is a blank form field
    s = re.sub(r"\bNO\b\.?(?!\s*[-.]?\s*\d)", " ", s, flags=re.IGNORECASE)
    s = re.sub(r"\s+", " ", s).strip(" ,.-")
    s = _dedupe_repeats(s)
    # "202001 - 202001" -> "202001"
    s = re.sub(r"\b(\d{6})\b(?:\s*-\s*\1\b)+", r"\1", s)
    s = re.sub(r"\s+", " ", s).strip(" ,.-")

    if len(_pincodes(s)) > 1:                 # two DIFFERENT pincodes: flagged, never "fixed"
        flags.append("DOUBLE_PINCODE")
        flags.append("CONFLICTING_PINCODES")
    if len(s) > MAX_ADDRESS_CHARS:
        s = s[:MAX_ADDRESS_CHARS].rsplit(" ", 1)[0]
        flags.append("ADDRESS_TRUNCATED")
    return (s if len(s) >= 5 else None), flags


# --------------------------------------------------------------------------
# Vocabulary
# --------------------------------------------------------------------------
# Words that say WHAT a place is (or are filler), not WHICH place it is.
POI_GENERIC_WORDS = {
    # religious
    "mandir", "mandar", "mandeer", "mandiir", "temple", "devasthan", "devalaya", "shivalaya",
    "thakurbari", "kshetra", "koil", "kovil", "dham", "peeth", "sthan", "asthan",
    "masjid", "majid", "masjeed", "mosque", "jama", "idgah", "mazar", "dargah",
    "church", "girja", "chapel", "gurudwara", "gurdwara", "gurudawara", "sahib",
    "math", "mutt", "samadhi", "ashram",
    # education / health
    "school", "vidyalaya", "vidhyalaya", "vidyamandir", "college", "collage", "mahavidyalaya",
    "university", "academy", "institute", "coaching", "pathshala", "shala", "anganwadi",
    "primary", "secondary", "public", "high",
    "hospital", "aspatal", "haspatal", "clinic", "dispensary", "nursing", "home", "medical",
    "pharmacy", "chemist", "phc", "chc", "centre", "center",
    # government / finance / shops / transport
    "bank", "atm", "branch", "post", "office", "police", "thana", "station", "panchayat", "gram",
    "tehsil", "tahsil", "court", "sachivalaya", "ration",
    "shop", "store", "dukan", "mart", "bazaar", "market", "hotel", "dhaba", "petrol", "pump",
    "showroom", "traders", "enterprises", "agency", "kirana", "godown", "bus", "stand", "stop",
    "railway", "chowk", "chauraha", "tiraha", "circle", "crossing", "naka", "gate",
    "cross", "junction", "square", "flyover", "bridge",
    # company suffixes / building words
    "ltd", "limited", "pvt", "private", "llp", "inc",
    "homes", "apartments", "towers", "complex", "villa", "villas", "heights",
    # titles / directions / filler
    "shri", "shree", "sri", "ji", "the", "of", "and", "ka", "ki", "ko", "ke", "se",
    "wale", "wali", "wala", "near", "nearby", "nr", "opp", "opposite", "behind", "beside",
    "front", "samne", "pass", "paas", "side", "back",
    # address structure
    "house", "plot", "flat", "floor", "ground", "no", "number", "gali", "lane", "road", "marg", "street",
    "colony", "vihar", "enclave", "society", "apartment", "tower", "sector", "block", "phase",
    "village", "vill", "ward", "dist", "district", "taluka", "tal",
}
# Junction-type words: "<Name> chauraha" is the junction of the area called <Name>, not a building
JUNCTION_WORDS = {"chowk", "chauraha", "tiraha", "circle", "crossing", "naka", "gate", "stand",
                  "stop", "bus", "railway", "station", "bazaar", "market", "cross", "junction",
                  "square", "flyover", "bridge"}
# Deity / saint names: real names, but nearly every village has several -> weaker evidence
COMMON_DEITY_WORDS = {
    "shiv", "shankar", "mahadev", "hanuman", "bajrang", "ram", "krishna", "ganesh", "balaji",
    "durga", "kali", "mata", "devi", "sai", "baba", "bhairav", "shani", "ambe", "ambaji",
}
# Google types meaning "an area or a road", not a specific landmark
AREA_ONLY_TYPES = {
    "locality", "sublocality", "sublocality_level_1", "sublocality_level_2",
    "sublocality_level_3", "neighborhood", "political", "postal_code", "colloquial_area",
    "country", "administrative_area_level_1", "administrative_area_level_2",
    "administrative_area_level_3", "administrative_area_level_4",
}
AREA_PLACE_TYPES = AREA_ONLY_TYPES | {"route"}
# Words that introduce a landmark BEFORE its name: "NEAR X", "OPP X"
LANDMARK_INTRO_WORDS = {"near", "nr", "nearby", "opp", "opposite", "behind", "bh", "beside",
                        "front", "infront", "samne", "pass", "paas", "adjacent", "adj", "next"}
# Hindi / Gujarati post-positions AFTER the name: "X ke samne", "X ni same", "X wali gali"
POSTPOSITION_WORDS = {"samne", "same", "paas", "pass", "pase", "baju", "bajuma", "bagal",
                      "wali", "wale", "wala"}
LANDMARK_WORDS = LANDMARK_INTRO_WORDS | POSTPOSITION_WORDS

# --------------------------------------------------------------------------
# Stage 4: Synonym & Entity Normalization Dictionary
# --------------------------------------------------------------------------
SYNONYM_DICT = {
    # Religious / Landmarks
    "mandir": "temple",
    "mandiram": "temple",
    "mandeer": "temple",
    "mandiir": "temple",
    "devasthan": "temple",
    "devalaya": "temple",
    "shivalaya": "temple",
    "thakurbari": "temple",
    "kovil": "temple",
    "koil": "temple",
    "masjid": "mosque",
    "majid": "mosque",
    "masjeed": "mosque",
    "girja": "church",
    "gurudwara": "gurdwara",
    "gurudawara": "gurdwara",
    # Road / Thoroughfare
    "rd": "road",
    "st": "street",
    "strt": "street",
    "ave": "avenue",
    "av": "avenue",
    "mrg": "marg",
    "ln": "lane",
    "blvd": "boulevard",
    "rasta": "road",
    "salai": "road",
    "sarani": "road",
    "byepass": "bypass",
    # Buildings / Housing
    "bldg": "building",
    "bldng": "building",
    "apt": "apartment",
    "apts": "apartments",
    "appartments": "apartments",
    "appartment": "apartment",
    "soc": "society",
    "cmplx": "complex",
    "cplx": "complex",
    "hsg": "housing",
    "clny": "colony",
    "col": "colony",
    "twr": "tower",
    "twrs": "towers",
    "ht": "heights",
    "hts": "heights",
    "encl": "enclave",
    "vil": "village",
    "vill": "village",
    # Institutions / Commerce
    "hosp": "hospital",
    "haspatal": "hospital",
    "aspatal": "hospital",
    "disp": "dispensary",
    "univ": "university",
    "coll": "college",
    "inst": "institute",
    "acad": "academy",
    "sch": "school",
    "vid": "vidyalaya",
    "vidy": "vidyalaya",
    "stn": "station",
    "rly": "railway",
    "po": "post office",
    "ps": "police station",
    "mkt": "market",
    "bazar": "bazaar",
    "shwrm": "showroom",
    "ltd": "limited",
    "pvt": "private",
    "indl": "industrial",
    "estt": "estate",
    # Administrative
    "govt": "government",
    "dist": "district",
    "dt": "district",
    "tal": "taluka",
    "tk": "taluk",
    "teh": "tehsil",
    "sec": "sector",
    "blk": "block",
    "flr": "floor",
    "grd": "ground",
    "gnd": "ground",
    "gf": "ground floor",
    # Orientations / Directions & Abbreviations
    "opp": "opposite",
    "oppo": "opposite",
    "nr": "near",
    "adj": "adjacent",
    "bh": "behind",
    "ext": "extension",
    "extn": "extension",
    "jn": "junction",
    "junc": "junction",
    "jct": "junction",
    "pl": "plot",
    "plt": "plot",
    "fl": "flat",
    "flt": "flat",
    "hse": "house",
    "hsng": "housing",
    "coop": "cooperative",
    "dept": "department",
    "corp": "corporation",
    "chauraha": "crossroad",
    "chowk": "square",
}


_IND_CONTEXT_RE = re.compile(
    r"\b(ind)\b\.?(?=\s+(?:estate|estt|area|park|zone|complex|colony|premises|plots?)\b)", re.I)


def normalize_synonyms(address: str, synonym_dict: dict = SYNONYM_DICT):
    """
    Stage 4: Normalize synonymous and equivalent terms before geocoding.
    Returns:
        (normalized_address: str, was_normalized: bool, normalized_terms: list[str])
    """
    if not address:
        return "", False, []

    normalized_terms = []

    # "IND" is only expanded when it is followed by a word that makes it clearly "industrial"
    # ("Ind Estate", "Ind. Area"); a bare "IND" could also be India / Indian / a name.
    def _ind(match):
        normalized_terms.append("ind -> industrial")
        word = match.group(1)
        return "INDUSTRIAL" if word.isupper() else ("Industrial" if word[0].isupper() else "industrial")

    address = _IND_CONTEXT_RE.sub(_ind, str(address))

    def replace_word(match):
        word = match.group(0)
        lower_word = word.lower()
        if lower_word in synonym_dict:
            canon = synonym_dict[lower_word]
            if canon.lower() != lower_word:
                if word.isupper():
                    rep = canon.upper()
                elif word[0].isupper():
                    rep = canon.capitalize()
                else:
                    rep = canon
                normalized_terms.append(f"{lower_word} -> {canon}")
                return rep
        return word

    norm_addr = re.sub(r"\b[A-Za-z]+(?:\.[A-Za-z]+)*\b", replace_word, str(address))
    unique_terms = list(dict.fromkeys(normalized_terms))
    was_normalized = len(unique_terms) > 0
    return norm_addr, was_normalized, unique_terms


# --------------------------------------------------------------------------
# Stage 3: Offline Geographic Names Dictionary & Spelling Error Detection
# --------------------------------------------------------------------------
KNOWN_GEO_NAMES = {
    # 28 States & 8 UTs (single words & component words)
    "andhra", "pradesh", "arunachal", "assam", "bihar", "chhattisgarh", "goa", "gujarat",
    "haryana", "himachal", "jharkhand", "karnataka", "kerala", "madhya", "maharashtra",
    "manipur", "meghalaya", "mizoram", "nagaland", "odisha", "punjab", "rajasthan",
    "sikkim", "tamil", "nadu", "telangana", "tripura", "uttar", "uttarakhand",
    "bengal", "delhi", "jammu", "kashmir", "ladakh", "andaman", "nicobar", "chandigarh",
    "dadra", "nagar", "haveli", "daman", "diu", "lakshadweep", "puducherry",
    # Top 150+ Indian Cities & Districts
    "mumbai", "bombay", "bengaluru", "bangalore", "hyderabad", "ahmedabad", "chennai", "madras",
    "kolkata", "calcutta", "surat", "pune", "poona", "jaipur", "lucknow", "kanpur", "nagpur",
    "indore", "thane", "bhopal", "visakhapatnam", "vizag", "patna", "vadodara", "baroda",
    "ghaziabad", "ludhiana", "agra", "nashik", "faridabad", "meerut", "rajkot", "kalyan",
    "dombivli", "vasai", "virar", "varanasi", "srinagar", "aurangabad", "dhanbad", "amritsar",
    "allahabad", "prayagraj", "howrah", "ranchi", "gwalior", "jabalpur", "coimbatore",
    "vijayawada", "jodhpur", "madurai", "raipur", "kota", "guwahati", "solapur", "hubli",
    "dharwad", "hubballi", "bareilly", "moradabad", "mysore", "mysuru", "gurgaon", "gurugram",
    "aligarh", "jalandhar", "tiruchirappalli", "trichy", "bhubaneswar", "salem", "bhayandar",
    "warangal", "thiruvananthapuram", "trivandrum", "bhiwandi", "saharanpur", "gorakhpur",
    "guntur", "bikaner", "amravati", "noida", "jamshedpur", "bhilai", "cuttack", "firozabad",
    "kochi", "cochin", "nellore", "bhavnagar", "dehradun", "durgapur", "asansol", "rourkela",
    "nanded", "kolhapur", "ajmer", "akola", "gulbarga", "kalaburagi", "jamnagar", "ujjain",
    "loni", "siliguri", "jhansi", "ulhasnagar", "sangli", "mangalore", "mangaluru", "erode",
    "belgaum", "belagavi", "kurnool", "ambattur", "tirunelveli", "malegaon", "gaya", "tiruppur",
    "davanagere", "kozhikode", "calicut", "mehsana", "kadi", "anand", "navsari", "vapi",
    "gandhinagar", "himatnagar", "palanpur", "porbandar", "bharuch", "valsad", "mathura",
    "vrindavan", "alwar", "bharatpur", "rohtak", "hisar", "panipat", "karnal", "sonipat",
    "ambala", "bathinda", "pathankot", "hoshiarpur", "shimla", "iglas", "hathras", "kasganj",
    "mainpuri", "shikohabad", "tundla", "fatehabad", "bulandshahr", "khurja", "sikandrabad",
    # Prominent Localities / Suburbs
    "andheri", "bandra", "borivali", "malad", "kandivali", "ghatkopar", "kurla", "chembur",
    "dadar", "colaba", "juhu", "powai", "mulund", "bhandup", "goregaon", "jogeshwari",
    "santacruz", "khar", "matunga", "sion", "wadala", "parel", "worli", "byculla", "mazgaon",
    "girgaon", "walkeshwar", "mahalaxmi", "chincholi", "bunder", "lokhandwala", "versova",
    "oshiwara", "marol", "dharavi", "mahim", "koramangala", "indiranagar", "jayanagar",
    "whitefield", "marathahalli", "hennur", "hebbal", "yelahanka", "banashankari",
    "rajajinagar", "malleshwaram", "basavanagudi", "ulsoor", "bellandur", "anekal", "jigani",
    "bommasandra", "vadapalani", "velachery", "mylapore", "thiruvanmiyur", "guindy",
    "tambaram", "chromepet", "porur", "alwarpet", "nungambakkam", "egmore", "royapettah",
    "kilpauk", "perambur", "kodambakkam", "kavarai", "madhapur", "gachibowli", "secunderabad",
    "kukatpally", "dilsukhnagar", "charminar", "begumpet", "ameerpet", "kondapur", "miyapur",
    "navrangpura", "satellite", "bodakdev", "vastrapur", "paldi", "maninagar", "naroda",
    "bapunagar", "chandkheda", "gota", "thaltej", "belanganj", "tinbatti",
    "umaria", "umariya", "sihora", "khitola",
    # Common Geographic Entity Words & Suffixes
    "road", "street", "marg", "rasta", "galli", "gali", "lane", "avenue", "drive", "highway",
    "expressway", "bypass", "chowk", "square", "circle", "crossing", "chauraha", "tiraha",
    "naka", "gate", "dwar", "nagar", "pur", "puri", "puram", "vihar", "enclave", "colony",
    "society", "layout", "apartment", "apartments", "residency", "complex", "arcade",
    "plaza", "tower", "towers", "heights", "estate", "park", "garden", "nagari", "palli",
    "halli", "gaon", "gram", "kheda", "taluk", "taluka", "tehsil", "district", "market",
    "bazaar", "bazar", "bunder", "point", "corner", "block", "sector", "phase",
}

VALID_ALTERNATIVES = {
    "bengaluru": {"bangalore"}, "bangalore": {"bengaluru"},
    "mumbai": {"bombay"}, "bombay": {"mumbai"},
    "kolkata": {"calcutta"}, "calcutta": {"kolkata"},
    "chennai": {"madras"}, "madras": {"chennai"},
    "vadodara": {"baroda"}, "baroda": {"vadodara"},
    "pune": {"poona"}, "poona": {"pune"},
    "kochi": {"cochin"}, "cochin": {"kochi"},
    "thiruvananthapuram": {"trivandrum"}, "trivandrum": {"thiruvananthapuram"},
    "kozhikode": {"calicut"}, "calicut": {"kozhikode"},
    "varanasi": {"banaras", "benares", "kashi"},
    "prayagraj": {"allahabad"}, "allahabad": {"prayagraj"},
    "gurugram": {"gurgaon"}, "gurgaon": {"gurugram"},
    "mysuru": {"mysore"}, "mysore": {"mysuru"},
    "belagavi": {"belgaum"}, "belgaum": {"belagavi"},
    "hubballi": {"hubli"}, "hubli": {"hubballi"},
    "kalaburagi": {"gulbarga"}, "gulbarga": {"kalaburagi"},
    "mangalore": {"mangaluru"}, "mangaluru": {"mangalore"},
    "puducherry": {"pondicherry"}, "pondicherry": {"puducherry"},
    "odisha": {"orissa"}, "orissa": {"odisha"},
    "chhatrapati sambhajinagar": {"aurangabad"}, "aurangabad": {"chhatrapati sambhajinagar"},
    "wadi": {"vadi"}, "vadi": {"wadi"},
    "pur": {"pore"}, "pore": {"pur"},
}

# Standard landmark, civic, commercial and infrastructure words for offline spelling validation
STANDARD_LANDMARK_WORDS = {
    # Religious / Spiritual
    "mandir", "temple", "masjid", "mosque", "church", "gurudwara", "dargah", "ashram",
    "devasthan", "devalaya", "shivalaya", "math", "mutt", "dham", "peeth", "sthan", "chapel",
    "derasar", "bhavan", "bhawan",
    # Education
    "school", "college", "university", "vidyalaya", "academy", "institute", "pathshala",
    "anganwadi", "coaching", "hostel", "campus",
    # Health & Medical
    "hospital", "clinic", "dispensary", "pharmacy", "chemist", "nursing", "medical",
    "centre", "center", "laboratory", "lab",
    # Government / Civic / Finance
    "bank", "office", "police", "thana", "station", "panchayat", "court", "tehsil",
    "sachivalaya", "post", "corporation", "samiti", "collectorate",
    # Commercial & Services
    "basti", "bazaar", "market", "shop", "store", "dukan", "mart", "hotel", "dhaba",
    "petrol", "pump", "showroom", "godown", "agency", "traders", "enterprises",
    # Housing & Layout
    "apartment", "apartments", "society", "tower", "towers", "heights", "complex",
    "villa", "villas", "residency", "enclave", "layout", "colony", "estate", "house",
    "plot", "floor", "flat", "ground",
    # Infrastructure & Transit
    "road", "street", "marg", "lane", "gali", "chowk", "chauraha", "tiraha", "circle",
    "crossing", "naka", "gate", "stand", "stop", "railway", "junction", "bridge",
    "flyover", "village", "ward", "block", "sector", "phase", "nagar", "vihar",
    "puram", "puri", "palli", "halli", "kheda", "gaon",
}

# Stage 3: Offline Non-Noun Words for Spelling Error Detection
# In addresses, nouns (names of people, places, villages, cities, districts, states, deities,
# and common landmarks) have wide regional variation and transliteration differences.
# Spelling error detection operates EXCLUSIVELY on non-noun words:
# prepositions, postpositions, and qualifying spatial/directional descriptors.
KNOWN_NON_NOUN_WORDS = {
    # Prepositions & Positional indicators (English)
    "near", "nearby", "opposite", "behind", "beside", "adjacent", "infront", "front",
    "across", "between", "inside", "outside", "above", "below", "under", "next",
    "around", "against", "towards", "within", "along", "through",
    # Hindi / Gujarati / Regional Postpositions & Positional words
    "samne", "paas", "pass", "pase", "baju", "bajuma", "bagal", "pichhe", "aage",
    "wali", "wale", "wala",
    # Directional / Spatial / Qualifying Adjectives
    "central", "main", "cross", "upper", "lower", "middle", "inner", "outer",
    "east", "eastern", "west", "western", "north", "northern", "south", "southern",
    "new", "old", "greater",
}

# Closed-class address vocabulary: ordinary English / Hindi address words with ONE correct spelling.
# Unlike village, person or city names they have no regional variants, so a near-miss is a real typo
# ("STREAT", "COLANY", "SOCIATY", "APARTMNT"). Only words of 5+ letters are listed - shorter ones are too
# easily a real name.
GENERIC_ADDRESS_VOCAB = {
    "street", "colony", "society", "apartment", "apartments", "building", "complex", "junction", "hospital",
    "school", "college", "temple", "masjid", "market", "plaza", "floor", "ground", "bazaar", "bazar",
    "chowk", "circle", "crossing", "bypass", "highway", "station", "garden", "ground", "tower", "towers",
    "residency", "heights", "enclave", "arcade", "chambers", "industrial", "estate", "village", "district",
    "backside", "behind", "beyond", "besides", "adjoining", "facing", "upstairs", "downstairs", "entrance",
    "opposite", "number", "house", "plot", "shop",
}
# Typo targets = descriptor words + address vocabulary (5+ letters). Names of places are NOT targets.
SPELLING_TARGETS = {w for w in (KNOWN_NON_NOUN_WORDS | GENERIC_ADDRESS_VOCAB) if len(w) >= 5}

# Known nouns set (cities, states, landmarks, deities, units) to explicitly skip from spelling checks
ALL_KNOWN_NOUNS = (
    KNOWN_GEO_NAMES
    | STANDARD_LANDMARK_WORDS
    | COMMON_DEITY_WORDS
    | POI_GENERIC_WORDS
)

# For backward compatibility
ALL_KNOWN_SPELLING_WORDS = KNOWN_NON_NOUN_WORDS


# Real place / person-name words that happen to be 1-2 letters away from a big-city name ("Bopal" vs "Bhopal").
# They are never treated as typos. Add your own with GEO_SPELLING_ALLOWLIST="word1,word2" or one word per
# line in spelling_allowlist.txt (next to the script or in the folder you run it from; "#" starts a comment).
_BUILTIN_NOT_TYPOS = {"bopal", "banjara", "sankari", "salam", "saleem", "surati", "kanpuria", "suratgarh"}


def _load_not_typos() -> set:
    words = set(_BUILTIN_NOT_TYPOS)
    words.update(w.strip().lower() for w in os.environ.get("GEO_SPELLING_ALLOWLIST", "").split(",") if w.strip())
    here = os.path.dirname(os.path.abspath(__file__)) if "__file__" in globals() else os.getcwd()
    for folder in dict.fromkeys([os.getcwd(), here]):
        path = os.path.join(folder, "spelling_allowlist.txt")
        if os.path.isfile(path):
            try:
                with open(path, encoding="utf-8") as fh:
                    for line in fh:
                        line = line.split("#", 1)[0].strip().lower()
                        if line:
                            words.add(line)
            except OSError:
                pass
    return words


NOT_TYPOS = _load_not_typos()


def _edit_distance(a: str, b: str) -> int:
    """Optimal-string-alignment distance: insert / delete / replace / swap two neighbours = 1 edit."""
    prev2, prev = None, list(range(len(b) + 1))
    for i in range(1, len(a) + 1):
        cur = [i] + [0] * len(b)
        for j in range(1, len(b) + 1):
            cost = 0 if a[i - 1] == b[j - 1] else 1
            cur[j] = min(prev[j] + 1, cur[j - 1] + 1, prev[j - 1] + cost)
            if i > 1 and j > 1 and a[i - 1] == b[j - 2] and a[i - 2] == b[j - 1]:
                cur[j] = min(cur[j], prev2[j - 2] + 1)
        prev2, prev = prev, cur
    return prev[-1]


def google_spelling_variants(address: str, google_words, skip=frozenset()):
    """Place names cannot be checked offline, but Google has just told us how it spells this place. An address
    word that is NOT in Google's answer yet is 1 keystroke (2 on a long word) from a word that IS, is very
    probably a misspelling or an alternate transliteration of it: ("AHMDABAD" -> "ahmedabad").
    Returns [(address_word, google_spelling), ...]. Informational only - it never changes the score."""
    google_words = {w for w in google_words if len(w) >= 5 and w.isalpha()}
    present = {_normalize(w) for w in address.split()}
    out = []
    for word in get_major_words(address):
        w = _normalize(word)
        if len(w) < 5 or not w.isalpha() or w in google_words or w in skip:
            continue
        if (w in ALL_KNOWN_NOUNS or w in NOT_TYPOS or w in SYNONYM_DICT or w in KNOWN_NON_NOUN_WORDS
                or w in SPELLING_TARGETS or w in STOPWORDS):
            continue
        best, best_d = None, 99
        for g in google_words:
            if g in present or abs(len(g) - len(w)) > 2 or g[0] != w[0]:
                continue
            d = _edit_distance(w, g)
            if d == 1 or (d == 2 and len(w) >= 9):
                if d < best_d:
                    best, best_d = g, d
        if best:
            out.append((word, best))
    return out


def _typo_kind(word: str, target: str):
    """Is `word` a plausible keyboard typo of `target`?  Returns "error", "uncertain" or None.
    Real typos are 1 keystroke away (dropped / doubled / swapped / wrong letter) and keep the first letter.
    A different word that merely looks similar ("Upperu", "Maina") is not a typo: a letter ADDED AT THE END is
    only accepted when it just doubles the last letter ("nearr", "centrall")."""
    w, k = word.lower(), target.lower()
    if len(w) < 5 or len(k) < 5 or w == k or w[0] != k[0]:
        return None
    d = _edit_distance(w, k)
    if d == 1:
        if len(w) == len(k) == 5 and sorted(w) != sorted(k):
            return None                                   # 5 letters, one letter swapped for another: a different word ("Bagan" / "bagal")
        if len(w) == len(k) + 1:                          # one extra letter
            spots = [i for i in range(len(w)) if w[:i] + w[i + 1:] == k]
            if not any(i < len(w) - 1 or (i > 0 and w[i] == w[i - 1]) for i in spots):
                return None
        return "error"
    if d == 2 and len(w) >= 8 and w[-1] == k[-1]:
        return "uncertain"
    return None


# Index of typo targets by first letter: a typo keeps its first letter, so each word is compared with a handful
# of targets instead of all of them.
_TARGETS_BY_FIRST = {}
for _k in sorted(SPELLING_TARGETS):
    _TARGETS_BY_FIRST.setdefault(_k[0], []).append(_k)

_GEO_NEIGHBOURS = {"village", "vill", "nagar", "colony", "pur", "puri", "vihar", "society", "enclave", "road",
                   "street", "marg", "tehsil", "taluk", "district", "dist"}


@lru_cache(maxsize=200_000)
def _spell_candidate(w_low: str):
    """(kind, target) when the word looks like a typo of a descriptor / address word, else None.
    Depends only on the word, so the answer is cached: real address data repeats the same words endlessly."""
    if len(w_low) < 5:
        return None
    if (w_low in KNOWN_NON_NOUN_WORDS or w_low in SPELLING_TARGETS
            or (w_low.endswith("s") and w_low[:-1] in SPELLING_TARGETS)):
        return None                                    # correctly spelled
    if (w_low in ALL_KNOWN_NOUNS or w_low in NOT_TYPOS or w_low in SYNONYM_DICT
            or w_low in COMMON_DEITY_WORDS or w_low in POI_GENERIC_WORDS):
        return None                                    # a known noun: never a typo
    for canon, alts in VALID_ALTERNATIVES.items():
        if w_low == canon or w_low in alts:
            return None                                # recognised alternate transliteration
    best = None                                        # (edit distance, -similarity, target, kind): lowest wins
    for k in _TARGETS_BY_FIRST.get(w_low[0], ()):
        if abs(len(w_low) - len(k)) > 2:
            continue
        kind = _typo_kind(w_low, k)
        if kind is None:
            continue
        cand = (_edit_distance(w_low, k), -_sim(w_low, k), k, kind)
        if best is None or cand < best:                # ties on distance go to the closer spelling, then A-Z
            best = cand
    return (best[3], best[2]) if best else None


def detect_spelling_errors(address: str, known_names: set = None,
                           error_threshold: float = SPELLING_ERROR_THRESHOLD,
                           uncertain_min: float = SPELLING_UNCERTAIN_MIN):
    """
    Stage 3: offline spelling check on descriptor words and ordinary address vocabulary
    (near, opposite, behind, street, colony, society, apartment ...). Names of places, people and deities are
    never treated as typos here; misspelled place names are caught after Google answers (SPELLING_VARIANT).
    Returns:
        (has_error: bool, suspected_words: list[str], suggestions: list[str],
         is_uncertain: bool, confidence_score: int)
    """
    suspected_errors, suggested_corrections = [], []
    uncertain_words, uncertain_suggestions = [], []
    max_sim_found = 0.0
    tokens = None                                       # built only if a candidate needs the context check

    for word in get_major_words(address):
        w_low = word.lower()
        if known_names is None:
            cand = _spell_candidate(w_low)
        else:                                           # caller supplied its own vocabulary: no cache, no index
            cand = None
            if len(w_low) >= 5 and w_low not in known_names:
                for k in known_names:
                    kind = _typo_kind(w_low, k) if abs(len(w_low) - len(k)) <= 2 else None
                    if kind:
                        cand = (kind, k)
                        break
        if cand is None:
            continue
        kind, target = cand

        # A word beside "village / nagar / colony / road ..." is a place name, not a typo.
        if tokens is None:
            tokens = [_normalize(w) for w in address.split()]
        norm = _normalize(w_low)
        idx = tokens.index(norm) if norm in tokens else -1
        if idx != -1:
            around = (tokens[idx - 1] if idx > 0 else None, tokens[idx + 1] if idx + 1 < len(tokens) else None)
            if any(n in _GEO_NEIGHBOURS for n in around if n):
                continue

        if kind == "error":
            suspected_errors.append(word)
            suggested_corrections.append(target)
            max_sim_found = max(max_sim_found, max(_sim(w_low, target), error_threshold))
        else:
            uncertain_words.append(word)
            uncertain_suggestions.append(target)

    if suspected_errors:
        span = SCORE_SPELLING_MAX - SCORE_SPELLING_MIN
        frac = min(1.0, max(0.0, (max_sim_found - error_threshold) / (1.0 - error_threshold)))
        score = SCORE_SPELLING_MIN + int(frac * span)
        return True, suspected_errors, suggested_corrections, False, score

    if uncertain_words:
        return False, uncertain_words, uncertain_suggestions, True, SCORE_SPELLING_MIN

    return False, [], [], False, 0


# --------------------------------------------------------------------------
# Persistent API cache (SQLite)
# --------------------------------------------------------------------------
class DiskCache:
    """Stores the trimmed raw API answer per request, so scoring changes never need new calls."""

    def __init__(self, path, max_age_days=DEFAULT_CACHE_MAX_AGE_DAYS):
        self.max_age_days = max_age_days if (max_age_days and max_age_days > 0) else None
        self.conn = sqlite3.connect(path, timeout=30, check_same_thread=False)
        self._lock = threading.Lock()               # one connection shared by all worker threads
        try:
            self.conn.execute("PRAGMA journal_mode=WAL")
        except sqlite3.DatabaseError:
            pass
        self.conn.execute(
            "CREATE TABLE IF NOT EXISTS api_cache ("
            "key TEXT PRIMARY KEY, response TEXT NOT NULL, saved_at TEXT DEFAULT CURRENT_TIMESTAMP)")
        self.conn.commit()

    def get(self, key):
        with self._lock:
            if self.max_age_days is None:
                row = self.conn.execute("SELECT response FROM api_cache WHERE key=?", (key,)).fetchone()
            else:
                row = self.conn.execute(
                    "SELECT response FROM api_cache WHERE key=? AND saved_at >= datetime('now', ?)",
                    (key, f"-{int(self.max_age_days)} days")).fetchone()
        if not row:
            return None
        try:
            return json.loads(row[0])
        except ValueError:
            return None                      # corrupt row -> treat as a miss

    def set(self, key, data):
        with self._lock:
            self.conn.execute("INSERT OR REPLACE INTO api_cache (key, response) VALUES (?, ?)",
                              (key, json.dumps(data)))
            self.conn.commit()

    def close(self):
        with self._lock:
            self.conn.close()


# --------------------------------------------------------------------------
# Google API client
# --------------------------------------------------------------------------
def _trim_geocode(data: dict) -> dict:
    results = []
    for r in (data.get("results") or [])[:1]:
        try:
            geom = r["geometry"]
            results.append({
                "formatted_address": r.get("formatted_address", ""),
                "types": r.get("types", []),
                "components": [{"long_name": c.get("long_name", ""), "types": c.get("types", [])}
                               for c in r.get("address_components", [])],
                "geometry": {"location": {"lat": geom["location"]["lat"], "lng": geom["location"]["lng"]},
                             "location_type": geom.get("location_type", "UNKNOWN")},
                "partial_match": bool(r.get("partial_match", False)),
                "place_id": r.get("place_id"),
            })
        except (KeyError, TypeError):
            continue
    return {"status": data.get("status"), "results": results}


def _trim_places(data: dict) -> dict:
    results = []
    for r in (data.get("results") or [])[:10]:
        try:
            loc = r["geometry"]["location"]
            results.append({
                "name": r.get("name"),
                "formatted_address": r.get("formatted_address", ""),
                "types": r.get("types", []),
                "geometry": {"location": {"lat": loc["lat"], "lng": loc["lng"]}},
                "place_id": r.get("place_id"),
            })
        except (KeyError, TypeError):
            continue
    return {"status": data.get("status"), "results": results}


class ApiClient:
    """Cached, retrying client for the two Google endpoints."""

    def __init__(self, api_key, cache=None, region="in", cache_only=False, max_api_calls=None,
                 session=None, sleep=time.sleep, max_qps=DEFAULT_MAX_QPS):
        self.api_key = api_key
        self.cache = cache
        self.region = region
        self.cache_only = cache_only
        self.max_api_calls = max_api_calls
        self._shared_session = session               # tests may inject one; otherwise one Session per thread
        self._local = threading.local()
        self._sleep = sleep
        self.stats = {"api_calls": 0, "cache_hits": 0}
        self._lock = threading.Lock()                # protects stats and the --max-api-calls budget
        self._rate_lock = threading.Lock()
        self._min_interval = (1.0 / max_qps) if (max_qps and max_qps > 0) else 0.0
        self._next_slot = 0.0
        self.stop_event = None                       # set by the run loop to make workers stop promptly

    # -- public -----------------------------------------------------------
    def geocode(self, address: str) -> dict:
        norm = _normalize(address)
        key = f"geo3|{self.region}|{norm}"
        legacy = f"geo2|{self.region}||{norm}"         # entries written by the v1 script
        params = {"address": address, "region": self.region, "language": "en"}
        return self._get(GEOCODING_URL, params, key, [legacy], _trim_geocode)

    def places(self, query: str, bias=None, radius=None) -> dict:
        norm = _normalize(query)
        params = {"query": query, "region": self.region, "language": "en"}
        loc = ""
        if bias:
            loc = f"{bias[0]:.3f},{bias[1]:.3f}"
            params["location"] = loc
            params["radius"] = int(radius or BIAS_DEFAULT_M)
        key = f"places4|{self.region}|{loc}|{params.get('radius', '')}|{norm}"
        legacy = []
        if not bias or params.get("radius") == 5000:   # v1 only ever used a 5 km radius
            legacy = [f"places3|{self.region}|{loc}|{norm}"]
        return self._get(PLACES_TEXT_SEARCH_URL, params, key, legacy, _trim_places)

    # -- internals ---------------------------------------------------------
    def _redact(self, text) -> str:
        text = str(text)
        if self.api_key:
            text = text.replace(self.api_key, "REDACTED")
        return re.sub(r"(key=)[^&\s'\"]+", r"\1REDACTED", text)

    def _session(self):
        if self._shared_session is not None:
            return self._shared_session
        sess = getattr(self._local, "session", None)
        if sess is None:
            sess = self._local.session = requests.Session()
        return sess

    def _pace(self):
        """Space real HTTP requests so ALL workers together stay under --max-qps."""
        if not self._min_interval:
            return
        with self._rate_lock:
            now = time.monotonic()
            wait = self._next_slot - now
            self._next_slot = max(now, self._next_slot) + self._min_interval
        if wait > 0:
            self._sleep(wait)

    def _backoff(self, attempt, extra=0.0):
        delay = min(BACKOFF_MAX_S, BACKOFF_BASE_S * (2 ** attempt)) + extra
        self._sleep(delay + random.uniform(0, 0.5))

    def _get(self, url, params, key, legacy_keys, trim):
        if self.cache is not None:
            for k in [key] + list(legacy_keys):
                cached = self.cache.get(k)
                if cached is not None:
                    with self._lock:
                        self.stats["cache_hits"] += 1
                    return cached
        if self.cache_only:
            raise CacheMiss(key)
        if not self.api_key:
            raise ApiAbort(f"{API_KEY_ENV} is not set")

        full = dict(params, key=self.api_key)
        last_error = "unknown error"
        for attempt in range(MAX_RETRIES):
            if self.stop_event is not None and self.stop_event.is_set():
                raise ApiAbort("run is stopping")
            with self._lock:                         # check + count atomically so workers cannot overshoot
                if self.max_api_calls is not None and self.stats["api_calls"] >= self.max_api_calls:
                    raise ApiAbort(f"--max-api-calls budget of {self.max_api_calls} reached")
                self.stats["api_calls"] += 1
            self._pace()
            try:
                resp = self._session().get(url, params=full, timeout=(CONNECT_TIMEOUT_S, READ_TIMEOUT_S))
            except requests.exceptions.RequestException as e:
                last_error = f"{type(e).__name__}: {self._redact(e)}"
                self._backoff(attempt)
                continue

            code = resp.status_code
            if code in (401, 403):
                raise ApiAbort(f"HTTP {code} from Google (key rejected or API not enabled)")
            if code == 429 or code >= 500:
                last_error = f"HTTP {code}"
                self._backoff(attempt)
                continue
            if code != 200:                              # other 4xx: this request is bad, retrying won't help
                return {"status": f"HTTP_{code}", "results": []}
            try:
                data = resp.json()
            except ValueError:
                last_error = "invalid JSON in response"
                self._backoff(attempt)
                continue

            status = data.get("status")
            if status in ("REQUEST_DENIED", "OVER_DAILY_LIMIT"):
                raise ApiAbort(f"{status}: {self._redact(data.get('error_message', 'no message'))}")
            if status in ("OVER_QUERY_LIMIT", "UNKNOWN_ERROR"):
                last_error = status
                self._backoff(attempt, extra=2.0 if status == "OVER_QUERY_LIMIT" else 0.0)
                continue

            trimmed = trim(data)
            if self.cache is not None and status in ("OK", "ZERO_RESULTS"):
                self.cache.set(key, trimmed)
            return trimmed

        raise TransientApiError(last_error)


# --------------------------------------------------------------------------
# Address context and geocode analysis
# --------------------------------------------------------------------------
class AddrCtx:
    """Pre-computed views of one address, shared by every comparison."""

    def __init__(self, address: str):
        self.text = _expand(address)
        self.tokens = self.text.split()
        self.pins = _pincodes(address)
        self.locality_words = [t for t in self.tokens
                               if len(t) >= 4 and not t.isdigit()
                               and t not in POI_GENERIC_WORDS and t not in LANDMARK_WORDS]
        self.meaningful = [t for t in self.tokens
                           if len(t) >= 3 and any(c.isalpha() for c in t)
                           and t not in POI_GENERIC_WORDS and t not in LANDMARK_WORDS]
        self.area_words: set = set()      # filled from an area-level geocode (see derive)


def _locality_overlap(ctx: AddrCtx, target_tokens, exclude_words=()):
    """True/False: do the address's locality words appear in `target_tokens`? None if nothing to compare."""
    words = [w for w in ctx.locality_words if not _fuzzy_in(w, exclude_words, 0.8)]
    if not words or not target_tokens:
        return None
    return any(_fuzzy_in(w, target_tokens) for w in words)


def geocode_lookup(client, address: str) -> dict:
    out = {"found": False, "lat": None, "lng": None, "status": None, "loc_type": None,
           "partial": False, "formatted_address": "", "types": set(), "pins": set(),
           "area_tokens": set()}
    data = client.geocode(address)
    out["status"] = data.get("status")
    results = data.get("results") or []
    if out["status"] == "OK" and results:
        r = results[0]
        loc = r["geometry"]["location"]
        fa = r.get("formatted_address", "")
        comps = r.get("components") or []
        pins = {c["long_name"] for c in comps if "postal_code" in c.get("types", [])
                and re.fullmatch(r"[1-9]\d{5}", c.get("long_name", ""))} or _pincodes(fa)
        area_types = {"locality", "sublocality", "sublocality_level_1", "sublocality_level_2",
                      "neighborhood", "administrative_area_level_1", "administrative_area_level_2",
                      "administrative_area_level_3", "postal_code", "country"}
        if comps:
            area_tokens = set()
            for c in comps:
                if area_types & set(c.get("types", [])):
                    area_tokens.update(_normalize(c.get("long_name", "")).split())
        else:                                    # entries cached by the v1 script have no components
            area_tokens = set(_normalize(" ".join(fa.split(",")[-3:])).split())
        out.update(found=True, lat=loc["lat"], lng=loc["lng"],
                   loc_type=r["geometry"].get("location_type", "UNKNOWN"),
                   partial=bool(r.get("partial_match", False)), formatted_address=fa,
                   types=set(r.get("types") or []), pins=set(pins), area_tokens=area_tokens)
    return out


def geocode_score(g: dict):
    """(score, category) from the geocode alone, before verification."""
    if not g["found"]:
        return 0, "NOT_FOUND"
    lt, types = g["loc_type"], g["types"]
    if lt == "ROOFTOP":
        return (SCORE_PARTIAL, "PARTIAL_MATCH") if g["partial"] else (SCORE_ROOFTOP, "ROOFTOP_EXACT")
    if lt == "RANGE_INTERPOLATED":
        return SCORE_INTERPOLATED, "INTERPOLATED"
    if "route" in types and not (types & {"street_address", "premise", "subpremise",
                                          "establishment", "point_of_interest"}):
        return SCORE_STREET, "STREET_LEVEL"
    return SCORE_AREA_LEVEL, "AREA_LEVEL"        # locality centre / area-level / unknown


def verify_geocode(ctx: AddrCtx, g: dict) -> dict:
    """
    Does Google's own address for the point agree with the input?
    status: MATCH | PIN_MISMATCH | LOCALITY_MISMATCH | NO_DATA
    """
    if not g["found"] or not g["formatted_address"]:
        return {"status": "NO_DATA", "pin_match": None, "locality_match": None}
    pin_match = None if (not ctx.pins or not g["pins"]) else bool(ctx.pins & g["pins"])
    target = _normalize(g["formatted_address"]).split()
    loc = _locality_overlap(ctx, target)
    hits = sum(1 for w in ctx.locality_words if _fuzzy_in(w, target))
    if pin_match is True:
        status = "MATCH"
    elif loc is False:
        status = "LOCALITY_MISMATCH"
    elif pin_match is False:
        status = "PIN_MISMATCH"
    elif pin_match is None and loc is None:
        status = "NO_DATA"
    else:
        status = "MATCH"
    return {"status": status, "pin_match": pin_match, "locality_match": loc, "locality_hits": hits}


# --------------------------------------------------------------------------
# Stage 5b: named estate / society / building -> one extra Places search
# --------------------------------------------------------------------------
NAMED_PLACE_RETRY = os.environ.get("GEO_NAMED_PLACE_RETRY", "1").strip().lower() not in ("0", "false", "no", "off")
NAMED_PLACE_KEYWORDS = {"estate", "society", "apartment", "apartments", "complex", "tower", "towers",
                        "park", "plaza", "residency", "heights", "enclave", "arcade", "chambers", "mall"}
_NAMED_SEGMENT_SPLIT = re.compile(r"[,;|()\n]|\s-\s")


def named_place_query(address: str, pins=None):
    """'B/4 HIND INDUSTRIAL ESTATE NEAR GUJARAT BOTTLING RAKHIAL - 380023' -> 'HIND INDUSTRIAL ESTATE 380023'.
    Returns None unless the address names an estate / society / building with at least one name word."""
    for segment in _NAMED_SEGMENT_SPLIT.split(str(address or "")):
        words = re.findall(r"[A-Za-z0-9]+", segment)
        cut = next((i for i, w in enumerate(words) if w.lower() in LANDMARK_INTRO_WORDS), len(words))
        words = words[:cut]                                   # drop "near ...", "opposite ..." onwards
        for i, w in enumerate(words):
            if w.lower() not in NAMED_PLACE_KEYWORDS:
                continue
            name = []
            for prev in reversed(words[:i]):
                if len(prev) < 2 or not prev.isalpha() or len(name) >= 3:
                    break                                     # unit numbers / initials end the name
                name.insert(0, prev)
            if any(n.lower() not in POI_GENERIC_WORDS and n.lower() not in LANDMARK_INTRO_WORDS for n in name):
                pin = (sorted(pins)[0] if pins else "")
                return " ".join(name + [w] + ([pin] if pin else []))
            break
    return None


# --------------------------------------------------------------------------
# Stage 5c: simplified queries for rows that would otherwise score 31
# --------------------------------------------------------------------------
SIMPLIFIED_RETRY = os.environ.get("GEO_SIMPLIFIED_RETRY", "1").strip().lower() not in ("0", "false", "no", "off")
SCORE_LOCALITY_VERIFIED = 38
LOCALITY_GEOFENCE_M = 500
_LOCALITY_TYPES = {"sublocality", "sublocality_level_1", "sublocality_level_2", "sublocality_level_3",
                   "neighborhood", "locality"}
_UNIT_WORDS = {"plot", "no", "number", "flat", "door", "house", "shop", "floor", "new", "old", "survey", "sy",
               "sno", "block", "gate", "unit", "room", "wing", "bldg", "building"}
_STATE_WORDS = {"tamilnadu", "tamil", "nadu", "maharashtra", "gujarat", "karnataka", "kerala", "india",
                "telangana", "andhra", "pradesh", "rajasthan", "punjab", "haryana", "bihar", "odisha",
                "bengal", "assam", "uttar", "madhya", "goa", "delhi"}


def simplified_queries(address: str, pins=None) -> list:
    """House / plot / door numbers carry no information for Google and often derail it. Returns up to two
    queries without them: (1) every remaining part, (2) only the most specific part(s) + pincode."""
    pin = sorted(pins)[0] if pins else ""
    segments = []
    for seg in re.split(r"[,;|\n]|\s-\s", str(address or "")):
        words = [w for w in re.findall(r"[A-Za-z0-9/\-]+", seg)]
        words = [w for w in words if not any(ch.isdigit() for ch in w) and w.lower() not in _UNIT_WORDS]
        if words:
            segments.append(words)
    if not segments:
        return []

    def dedupe(words):
        seen, out = set(), []
        for w in words:
            if w.lower() not in seen:
                seen.add(w.lower())
                out.append(w)
        return out

    q1 = " ".join(dedupe([w for seg in segments for w in seg] )).strip()
    if len(segments) >= 3:
        specific = [w for seg in segments[:2] for w in seg]
    else:                                       # "... FIRST STREET KASAKARANUR SURAMANGALAM": last name words
        flat = [w for seg in segments for w in seg
                if w.lower() not in POI_GENERIC_WORDS and w.lower() not in LANDMARK_WORDS
                and w.lower() not in _STATE_WORDS]
        specific = flat[-2:]
    q2 = " ".join(dedupe(specific)).strip()
    out = []
    for q in (q1, q2):
        q = f"{q} {pin}".strip()
        if q and q.lower() not in [o.lower() for o in out] and q.lower() != str(address).strip().lower():
            out.append(q)
    return out[:2]


def try_simplified(client, ctx, address: str, distinct_pins, current_lat=None, current_lng=None):
    """Runs the simplified queries and returns the best verified result or None.
    Verified = Google's pincode equals the address pincode AND a locality word of the address is in
    Google's answer; anything less is rejected."""
    best = None
    for q in simplified_queries(address, distinct_pins):
        try:
            sg = geocode_lookup(client, q)
        except CacheMiss:                       # --cache-only: never spend an API call here
            continue
        if not sg["found"]:
            continue
        v = verify_geocode(ctx, sg)
        if v["status"] != "MATCH" or v.get("pin_match") is not True or v.get("locality_hits", 0) < 1:
            continue
        types = sg["types"]
        if sg["loc_type"] in ("ROOFTOP", "RANGE_INTERPOLATED") or types & {"street_address", "premise", "subpremise"}:
            rank, cat, score = 3, "STREET_LEVEL", SCORE_STREET      # a point, but the house number was dropped
        elif "route" in types:
            rank, cat, score = 2, "STREET_LEVEL", SCORE_STREET
        elif types & _LOCALITY_TYPES:
            rank, cat, score = 1, "LOCALITY_VERIFIED", SCORE_LOCALITY_VERIFIED
        else:
            continue                            # postal-code / state level: no better than what we have
        if best is None or rank > best["rank"]:
            best = {"rank": rank, "cat": cat, "score": score, "g": sg, "ver": v, "query": q}
    return best


# --------------------------------------------------------------------------
# Places candidates
# --------------------------------------------------------------------------
class PlaceEval:
    """Verdict on one Places result (plain class: no import-time magic, works however it is loaded)."""

    def __init__(self, score, category, ratio=None, role=None, reason="", pin_match=None,
                 usable_area=False, flags=None, typos=None):
        self.typos = list(typos or [])  # [(word as written in the address, word in the place name)]
        self.score = score
        self.category = category
        self.ratio = ratio
        self.role = role                # PREMISE (the address itself) | LANDMARK (address is near it)
        self.reason = reason
        self.pin_match = pin_match
        self.usable_area = usable_area  # area-level hit in the right locality (coarse but valid)
        self.flags = list(flags or [])


def _landmark_role(tokens, first: int, last: int) -> str:
    if first < 0:
        return "PREMISE"
    before = tokens[max(0, first - 3):first]
    after = tokens[last + 1:last + 4]
    if any(t in LANDMARK_INTRO_WORDS for t in before) or any(t in POSTPOSITION_WORDS for t in after):
        return "LANDMARK"
    return "PREMISE"


def evaluate_place(place: dict, ctx: AddrCtx) -> PlaceEval:
    """
    Judge one Places result against the address, ignoring the geocode (see derive for that).
      - area / road results and generic-only names are never a landmark
      - a name that is just an area plus a junction word ("Belanganj chauraha") must be introduced
        as a landmark in the address, otherwise it is the junction of the locality
      - the locality words (or the pincode) must agree with the place's own address
      - a place the address says it is "near" scores lower than a place that IS the address
    """
    name = (place.get("name") or "").strip()
    types = set(place.get("types") or [])
    place_fa = place.get("formatted_address") or ""
    place_tokens = _normalize(place_fa).split()
    place_pins = _pincodes(place_fa)
    pin_match = None if (not ctx.pins or not place_pins) else bool(ctx.pins & place_pins)
    name_words = _expand(name).split()

    def locality_ok(exclude):
        if pin_match is True:
            return True
        return _locality_overlap(ctx, place_tokens, exclude) is not False

    def reject(reason, ratio=0.0):
        return PlaceEval(SCORE_INCOMPLETE, "INCOMPLETE_ADDRESS", ratio, reason=reason, pin_match=pin_match)

    if types & AREA_PLACE_TYPES:
        ok = locality_ok(name_words)
        ev = reject("AREA_TYPE" if ok else "WRONG_LOCALITY")
        ev.usable_area = ok
        return ev

    # Words of 1-2 letters are initials or filler ("T. Hosahalli", "At, post", "PO"), never evidence
    evidence = [w for w in name_words
                if len(w) >= 3 and w not in POI_GENERIC_WORDS and w not in ctx.area_words]
    if not evidence:
        return reject("GENERIC_OR_AREA_NAME")
    extras = [w for w in name_words if w not in evidence and len(w) >= 3]
    bare = len(evidence) == 1 and all(w in JUNCTION_WORDS or w in ctx.area_words for w in extras)

    sims, idxs, typos = [], [], []
    for t in evidence:
        best_s, best_i = 0.0, -1
        for i, a in enumerate(ctx.tokens):
            s = _sim(t, a)
            if s > best_s:
                best_s, best_i = s, i
        sims.append(best_s)
        if best_s >= MIN_TOKEN_SIMILARITY:
            idxs.append(best_i)
            if best_s < 1.0:
                typos.append((ctx.tokens[best_i], t))
    exact = all(s == 1.0 for s in sims)
    ratio = sum(sims) / len(sims)
    worst = min(sims)
    role = _landmark_role(ctx.tokens, min(idxs), max(idxs)) if idxs else "PREMISE"

    needed = SINGLE_WORD_SPELLING_MIN if len(evidence) == 1 else SPELLING_SIMILARITY_MIN
    if not exact and not (ratio >= needed and worst >= MIN_TOKEN_SIMILARITY):
        return reject("NAME_MISMATCH", round(ratio, 2))
    if bare and role != "LANDMARK":
        return reject("BARE_NAME", round(ratio, 2))
    if not locality_ok(name_words):
        return reject("WRONG_LOCALITY", round(ratio, 2))

    flags = []
    if exact:
        if role == "PREMISE":
            score, cat = SCORE_POI_PREMISE_BASE, "POI_MATCH"
        else:
            score, cat = SCORE_LANDMARK, "SYNONYMS_AND_SHORT_FORMS"
        ratio = 1.0
    else:
        # Place name words (evidence) are proper nouns. Since spelling mistake checks
        # work ONLY on non-noun words, minor transliteration differences in place names
        # are treated as valid name variations (POI_MATCH / SYNONYMS_AND_SHORT_FORMS), not SPELLING_MISTAKE.
        if role == "PREMISE":
            score = max(SCORE_POI_PREMISE_BASE, min(SCORE_POI_MAX, int(SCORE_POI_PREMISE_BASE * ratio)))
            cat = "POI_MATCH"
        else:
            score = max(SCORE_LANDMARK_MIN, min(SCORE_LANDMARK_MAX, int(SCORE_LANDMARK * ratio)))
            cat = "SYNONYMS_AND_SHORT_FORMS"
        flags.append("NAME_VARIANT")
    if pin_match is False and score > SCORE_LANDMARK_MAX:
        score = SCORE_LANDMARK_MAX
        flags.append("POI_PIN_MISMATCH")
    return PlaceEval(score, cat, round(ratio, 2), role, "", pin_match, False, flags,
                     typos if cat == "SPELLING_MISTAKE" else [])


# --------------------------------------------------------------------------
# Combine all stages
# --------------------------------------------------------------------------
def _blank_result(**kw) -> dict:
    cat = kw.get("category") or kw.get("derivation_type") or ""
    is_invalid = cat == "INVALID_INPUT" or kw.get("status") in ("Invalid/empty address", "INVALID_INPUT")
    is_incomplete = cat == "INCOMPLETE_ADDRESS"
    res = {
        "lat": None, "lng": None, "status": None, "source_api": "NONE", "derivation_type": "",
        "category": "", "match_ratio": None, "location_type": None, "geocode_location_type": None,
        "distance_m": None, "confidence_score": 0, "recommended_geofence_m": None,
        "place_name": None, "place_types": None, "formatted_address": "",
        "verification": "", "flags": [],
        # Stage & Validation fields
        "processing_stage": "",
        "match_classification": "",
        "address_completeness_status": "INCOMPLETE" if (is_invalid or is_incomplete) else "COMPLETE",
        "address_issue_category": "EMPTY_OR_INVALID_INPUT" if is_invalid else ("INCOMPLETE_ADDRESS" if is_incomplete else "NONE"),
        "original_address": "",
        "address_length": 0,
        "major_word_count": 0,
        "pincode_list": "",
        "pincode_count": 0,
        "spelling_error_detected": False,
        "suspected_misspelled_words": "",
        "suggested_spelling_corrections": "",
        "normalized_address": "",
        "synonym_normalization_applied": False,
        "normalized_terms": "",
        "geocoding_api_called": False,
        "places_api_called": False,
        # inputs for the remarks column
        "typos": [], "variants": [], "place_reject": None, "underlying": None, "pins": [],
    }
    res.update(kw)
    return res


def spelling_variants(ctx: AddrCtx, formatted_address: str, limit: int = 3):
    """
    Address words that are NOT in Google's own address but are a near match for one of its words
    ("othavadai" vs "oththavadai"). Remark only: Google already resolved the place, so no score change.
    """
    if not formatted_address:
        return []
    ftoks = set(_normalize(formatted_address).split())
    out = []
    for w in ctx.locality_words:
        if len(w) < 5 or w in ftoks:
            continue
        best, best_s = None, 0.0
        for t in ftoks:
            s = _sim(w, t)
            if s > best_s:
                best, best_s = t, s
        if best and 0.8 <= best_s < 1.0 and best not in ctx.tokens:
            out.append((w, best))
    return out[:limit]


def derive_coordinates_with_confidence(address: str, client=None, no_api: bool = False) -> dict:
    """
    6-stage cost-optimized address validation, classification & geocoding pipeline:
      No-API calls:
        Stage 1: Incomplete Address Detection (score <= 10)
        Stage 2: Duplicate / Conflicting PIN Code Detection (score 11-20)
        Stage 3: Offline Spelling Mistake Detection on non-noun words (score 21-30, halts without API)
      API Call:
        Stage 4: Synonyms (temple-mandir) & Short forms (abbreviations) (score 60-70)
        Stage 5: Google Places POI Match (score 90-99)
        Stage 6: Strict Exact Match (ROOFTOP verified -> score 100)
    """
    return _derive_core(address, client, no_api=no_api)


def _derive_core(address: str, client=None, no_api: bool = False) -> dict:
    """Execute the 6-stage sequential validation, normalization & geocoding pipeline."""
    # Stage 1: Incomplete Address Detection (score <= 10, NO API calls)
    is_inc, subcat, fails, major_words, pins = check_address_completeness(address)
    pin_list_str = ", ".join(sorted(pins))
    if is_inc:
        flags = ["INCOMPLETE_ADDRESS"] + [f for f in fails if f != "INCOMPLETE_ADDRESS"]
        inc_score = min(10, max(0, INCOMPLETE_SUBCAT_SCORES.get(subcat, 5)))
        res = _blank_result(
            status="INCOMPLETE_ADDRESS",
            source_api="VALIDATION_RULE",
            derivation_type=f"INCOMPLETE_ADDRESS ({subcat})",
            category="INCOMPLETE_ADDRESS",
            match_classification="INCOMPLETE_ADDRESS",
            processing_stage="STAGE_1_INCOMPLETE_DETECTION",
            confidence_score=inc_score,
            recommended_geofence_m=geofence_for_score(inc_score),
            flags=flags,
            verification="INCOMPLETE",
            pins=sorted(pins),
            pincode_list=pin_list_str,
            pincode_count=len(pins),
            address_length=len(address),
            major_word_count=len(major_words),
            address_completeness_status="INCOMPLETE",
            address_issue_category=subcat,
            original_address=address,
            normalized_address=address,
            geocoding_api_called=False,
            places_api_called=False,
        )
        res["completeness_details"] = {
            "subcat": subcat,
            "fails": fails,
            "length": len(address),
            "major_words": major_words,
            "pins": list(pins),
        }
        return res

    # Stage 2: Duplicate or Conflicting PIN Code Detection (score 11-20, NO API calls)
    distinct_pins = sorted(_pincodes(address))
    if len(distinct_pins) > 1:
        pin_cat = "DOUBLE_PINCODE" if len(distinct_pins) == 2 else "MULTIPLE_PINCODES"
        pin_score = 15 if len(distinct_pins) == 2 else 12
        flags = ["DOUBLE_PINCODE", "CONFLICTING_PINCODES"]
        res = _blank_result(
            status="CONFLICTING_PINCODES",
            source_api="VALIDATION_RULE",
            derivation_type=f"{pin_cat} ({', '.join(distinct_pins)})",
            category="DOUBLE_PINCODE",
            match_classification=pin_cat,
            processing_stage="STAGE_2_PINCODE_VALIDATION",
            confidence_score=pin_score,
            recommended_geofence_m=geofence_for_score(pin_score),
            flags=flags,
            verification="CONFLICTING_PINCODES",
            pins=distinct_pins,
            pincode_list=", ".join(distinct_pins),
            pincode_count=len(distinct_pins),
            address_length=len(address),
            major_word_count=len(major_words),
            address_completeness_status="COMPLETE",
            address_issue_category=pin_cat,
            original_address=address,
            normalized_address=address,
            geocoding_api_called=False,
            places_api_called=False,
        )
        return res

    # Stage 3: Offline Spelling Mistake Detection (score 21-30, NO API calls)
    # Operates ONLY on non-noun words; halts without calling Google API when SPELLING_ERROR_POLICY == "STOP".
    has_spelling_err, suspected, suggestions, is_uncertain, spell_score = detect_spelling_errors(address)
    if (has_spelling_err and SPELLING_ERROR_POLICY == "STOP") or \
            (is_uncertain and SPELLING_UNCERTAIN_POLICY == "STOP"):
        spell_cat = "SPELLING_MISTAKE"
        flags = ["SPELLING_ERROR"] if has_spelling_err else ["SPELLING_UNCERTAIN"]
        spell_score = max(SCORE_SPELLING_MIN, min(SCORE_SPELLING_MAX, spell_score))
        res = _blank_result(
            status="SPELLING_MISTAKE",
            source_api="VALIDATION_RULE",
            derivation_type=f"SPELLING_MISTAKE ({', '.join(suspected)})",
            category="SPELLING_MISTAKE",
            match_classification="SPELLING_MISTAKE",
            processing_stage="STAGE_3_SPELLING_VALIDATION",
            confidence_score=spell_score,
            recommended_geofence_m=geofence_for_score(spell_score),
            flags=flags,
            verification="SPELLING_MISTAKE",
            pins=distinct_pins,
            pincode_list=", ".join(distinct_pins),
            pincode_count=len(distinct_pins),
            address_length=len(address),
            major_word_count=len(major_words),
            address_completeness_status="COMPLETE",
            address_issue_category="SPELLING_MISTAKE",
            spelling_error_detected=True,
            suspected_misspelled_words=", ".join(suspected),
            suggested_spelling_corrections=", ".join(suggestions),
            original_address=address,
            normalized_address=address,
            geocoding_api_called=False,
            places_api_called=False,
        )
        return res

    # Stage 4: Synonym & Entity Normalization (score 60-70 preprocessing, CONTINUE to API)
    norm_address, was_normalized, norm_terms = normalize_synonyms(address)
    synonym_terms_str = ", ".join(norm_terms) if norm_terms else ""

    base_meta = {
        "original_address": address,
        "pins": distinct_pins,
        "pincode_list": ", ".join(distinct_pins),
        "pincode_count": len(distinct_pins),
        "address_length": len(address),
        "major_word_count": len(major_words),
        "address_completeness_status": "COMPLETE",
        "address_issue_category": "NONE",
        "normalized_address": norm_address,
        "synonym_normalization_applied": was_normalized,
        "normalized_terms": synonym_terms_str,
        "spelling_error_detected": bool(has_spelling_err or is_uncertain),
        "suspected_misspelled_words": ", ".join(suspected) if (has_spelling_err or is_uncertain) else "",
        "suggested_spelling_corrections": ", ".join(suggestions) if (has_spelling_err or is_uncertain) else "",
        "geocoding_api_called": not no_api,
        "places_api_called": False,
    }

    if no_api or client is None:
        flags = []
        if is_uncertain:
            flags.append("SPELLING_UNCERTAIN")
        if was_normalized:
            flags.append("SYNONYM_NORMALIZED")
        score = 65 if was_normalized else 70
        cat = "SYNONYMS_AND_SHORT_FORMS"
        res = _blank_result(
            status="PASSED_PRE_API",
            source_api="VALIDATION_RULE",
            derivation_type="SYNONYMS_AND_SHORT_FORMS",
            category="SYNONYMS_AND_SHORT_FORMS",
            match_classification="SYNONYMS_AND_SHORT_FORMS",
            processing_stage="STAGE_4_SYNONYM_NORMALIZATION" if was_normalized else "STAGE_PRE_API_VALIDATION",
            confidence_score=score,
            recommended_geofence_m=geofence_for_score(score),
            flags=flags,
            verification="OFFLINE_PASSED",
            **base_meta
        )
        return res

    # Stages 5 & 6: Proceed with Google Geocoding API using normalized address
    ctx = AddrCtx(norm_address)
    g = geocode_lookup(client, norm_address)
    if (has_spelling_err or is_uncertain) and g["found"]:
        # A word that Google's own address contains is spelled correctly: drop the suspicion.
        google_words = set(_normalize(g["formatted_address"]).split()) | set(g["area_tokens"])
        kept = [(w, sg) for w, sg in zip(suspected, suggestions)
                if not _fuzzy_in(_normalize(w), google_words, 0.9)]
        suspected, suggestions = [w for w, _ in kept], [sg for _, sg in kept]
        if not kept:
            has_spelling_err = is_uncertain = False
        base_meta["spelling_error_detected"] = bool(kept)
        base_meta["suspected_misspelled_words"] = ", ".join(suspected)
        base_meta["suggested_spelling_corrections"] = ", ".join(suggestions)
    ver = verify_geocode(ctx, g)
    g_score, g_cat = geocode_score(g)
    flags: list = []
    if has_spelling_err:
        flags.append("SPELLING_ERROR")
    elif is_uncertain:
        flags.append("SPELLING_UNCERTAIN")
    elif g["found"] and ver["status"] == "MATCH":
        # Layer B: Google found this place in the right pincode - compare how it spells the names.
        variants = google_spelling_variants(
            norm_address, set(_normalize(g["formatted_address"]).split()) | set(g["area_tokens"]))
        if variants:
            flags.append("SPELLING_VARIANT")
            base_meta["spelling_error_detected"] = True
            base_meta["suspected_misspelled_words"] = ", ".join(w for w, _ in variants)
            base_meta["suggested_spelling_corrections"] = ", ".join(sg for _, sg in variants)

    # Fast path: Stage 6 - Strict Exact Match (ROOFTOP + partial_match=False + verified -> 100)
    if g_cat == "ROOFTOP_EXACT" and not g.get("partial") and (ver["status"] in ("MATCH", "NO_DATA") or
                                     (ver["status"] == "PIN_MISMATCH" and ver.get("locality_hits", 0) >= 2)):
        if ver["status"] == "PIN_MISMATCH":
            flags.append("PIN_MISMATCH")
        res = _blank_result(
            lat=g["lat"], lng=g["lng"], status="EXACT_MATCH", source_api="GEOCODING_API",
            derivation_type="EXACT_MATCH", category="EXACT_MATCH",
            match_classification="EXACT_MATCH",
            processing_stage="STAGE_6_EXACT_MATCH",
            location_type=g["loc_type"], geocode_location_type=g["loc_type"],
            confidence_score=SCORE_ROOFTOP, recommended_geofence_m=geofence_for_score(SCORE_ROOFTOP),
            formatted_address=g["formatted_address"], verification=ver["status"], flags=flags,
            **base_meta)
        return res

    # Places search, biased toward the geocode when it can be believed (Stage 5 fallback)
    lt = g["loc_type"]
    bias = (g["lat"], g["lng"]) if (g["found"] and ver["status"] in ("MATCH", "NO_DATA")) else None
    base_meta["places_api_called"] = True
    p = client.places(norm_address, bias, BIAS_RADIUS_M.get(lt, BIAS_DEFAULT_M) if bias else None)
    results = (p.get("results") or [])[:MAX_PLACES_CANDIDATES]

    # Stage 5b: Google located only a street/area, but the address names an estate / society / building.
    extra_from = len(results)
    if (NAMED_PLACE_RETRY and g["found"] and g_cat in ("STREET_LEVEL", "AREA_LEVEL")
            and ver["status"] in ("MATCH", "NO_DATA")):
        extra_q = named_place_query(norm_address, distinct_pins)
        if extra_q:
            try:
                p2 = client.places(extra_q, bias, BIAS_RADIUS_M.get(lt, BIAS_DEFAULT_M) if bias else None)
            except CacheMiss:                                   # --cache-only: simply skip the extra search
                p2 = {}
            seen = {(r.get("place_id") or r.get("name")) for r in results}
            for r2 in (p2.get("results") or [])[:MAX_PLACES_CANDIDATES]:
                key2 = r2.get("place_id") or r2.get("name")
                if key2 not in seen:
                    seen.add(key2)
                    results.append(r2)

    corroborated = False
    if g["found"]:
        corroborated = any(haversine_m(g["lat"], g["lng"], r["geometry"]["location"]["lat"],
                                       r["geometry"]["location"]["lng"]) <= CORROBORATE_M
                           for r in results)
    hard_fail = g["found"] and (ver["status"] == "LOCALITY_MISMATCH" or
                                (ver["status"] == "PIN_MISMATCH" and not corroborated))
    unverified = False
    if hard_fail:
        flags.append("GEOCODE_UNVERIFIED")
        if g_score > SCORE_AREA_LEVEL:
            g_score, g_cat, unverified = SCORE_AREA_LEVEL, "AREA_LEVEL", True
    elif g["found"] and ver["status"] == "PIN_MISMATCH":
        flags.append("PIN_MISMATCH_CORROBORATED")
    trusted = g["found"] and not hard_fail

    if g["found"] and lt not in PRECISE_GEOCODE_TYPES:
        ctx.area_words = set(g["area_tokens"])        # area-level geocode: its words name the area, not a place

    # Judge every candidate on its own, then rank
    cands = []
    for i, r in enumerate(results):
        ev = evaluate_place(r, ctx)
        score, cat, cflags = ev.score, ev.category, list(ev.flags)
        if i >= extra_from and cat in ("POI_MATCH", "SYNONYMS_AND_SHORT_FORMS"):
            # The estate is found, the unit inside it is not: never better than a landmark match.
            cat, score = "SYNONYMS_AND_SHORT_FORMS", min(score, SCORE_LANDMARK)
            cflags.append("ESTATE_NAME_MATCH")
        d = None
        if g["found"]:
            loc = r["geometry"]["location"]
            d = haversine_m(g["lat"], g["lng"], loc["lat"], loc["lng"])
        if cat in ("POI_MATCH", "SYNONYMS_AND_SHORT_FORMS"):
            name_norm = _normalize(r.get("name", ""))
            if (cat == "POI_MATCH" and not set(_expand(r.get("name", "")).split()) <= (COMMON_DEITY_WORDS | POI_GENERIC_WORDS)
                    and sum(1 for x in results if _normalize(x.get("name", "")) == name_norm) == 1):
                score += 5
        if trusted and d is not None and cat != "AREA_LEVEL":
            if d > FAR_LIMIT_M.get(lt, FAR_DEFAULT_M):
                score, cat, ev.reason = SCORE_AREA_LEVEL, "AREA_LEVEL", "FAR_FROM_GEOCODE"
            elif lt in PRECISE_GEOCODE_TYPES and ver["status"] == "MATCH" \
                    and d > DISAGREE_CAP_M and score > SCORE_PARTIAL:
                score = SCORE_PARTIAL
                cflags.append("POI_GEOCODE_DISAGREE")
            elif d <= AGREE_M and cat == "POI_MATCH":
                score += 4
            elif d <= AGREE_M and cat == "SYNONYMS_AND_SHORT_FORMS":
                score += 5
        if cat == "POI_MATCH":
            score = max(SCORE_POI_PREMISE_BASE, min(SCORE_POI_MAX, score))
        elif cat == "SYNONYMS_AND_SHORT_FORMS":
            score = max(SCORE_LANDMARK_MIN, min(SCORE_LANDMARK_MAX, score))
        cands.append({"score": score, "idx": i, "place": r, "ev": ev, "cat": cat, "d": d, "flags": cflags})

    best = max(cands, key=lambda c: (c["score"], -c["idx"])) if cands else None

    res = None
    if g["found"]:
        if best and best["score"] > g_score:
            res = _poi_result(best, g, ver)
            res.update(base_meta)
            res["processing_stage"] = "STAGE_5_POI_MATCH" if best["cat"] == "POI_MATCH" else "STAGE_4_SYNONYM_NORMALIZATION"
            res["match_classification"] = best["cat"]
        else:
            stage = "STAGE_4_SYNONYM_NORMALIZATION"
            match_cls = "SYNONYMS_AND_SHORT_FORMS"
            final_score = max(SCORE_SYNONYM_MIN, min(SCORE_SYNONYM_MAX, 65))
            final_cat = "SYNONYMS_AND_SHORT_FORMS"
            res = _blank_result(
                lat=g["lat"], lng=g["lng"], status=g["status"], source_api="GEOCODING_API_FALLBACK",
                derivation_type=f"PARTIAL_{lt}" + ("_UNVERIFIED" if unverified else ""),
                category=final_cat, match_classification=match_cls, processing_stage=stage,
                location_type=lt, geocode_location_type=lt,
                distance_m=round(best["d"]) if best and best["d"] is not None else None,
                confidence_score=final_score, **base_meta)
    elif best and (best["score"] > SCORE_AREA_LEVEL or best["ev"].usable_area):
        res = _poi_result(best, g, ver)               # geocode failed; a trustworthy POI still helps
        res.update(base_meta)
        res["processing_stage"] = "STAGE_5_POI_MATCH" if best["cat"] == "POI_MATCH" else "STAGE_4_SYNONYM_NORMALIZATION"
        res["match_classification"] = best["cat"]
    else:
        status = g["status"] or (p.get("status") if p else None) or "NOT_FOUND"
        res = _blank_result(status=status, derivation_type="NOT_FOUND", category="INCOMPLETE_ADDRESS",
                            match_classification="INCOMPLETE_ADDRESS", processing_stage="STAGE_1_INCOMPLETE_DETECTION",
                            confidence_score=0, flags=flags, verification=ver["status"], **base_meta)
        return res

    if best:
        res["place_name"] = (best["place"].get("name") or "").strip() or None
        res["place_types"] = "|".join(best["place"].get("types") or []) or None
        flags.extend(f for f in best["flags"] if f not in flags)
        if best["cat"] == "SPELLING_MISTAKE":
            res["typos"] = best["ev"].typos            # noted in remarks even if the geocode won
        elif best["cat"] == "AREA_LEVEL":
            res["place_reject"] = best["ev"].reason or None
    res["variants"] = spelling_variants(ctx, g["formatted_address"]) if g["found"] else []
    res["formatted_address"] = g["formatted_address"]
    res["verification"] = ver["status"]
    res["flags"] = flags

    # The address passed the 3 completeness checks, so it is never reported as INCOMPLETE_ADDRESS.
    # Area-level or untrusted results get their own label and a score above 10.
    if res.get("category") == "AREA_LEVEL":
        res["category"] = res["match_classification"] = "LOW_CONFIDENCE"
        res["confidence_score"] = SCORE_LOW_CONFIDENCE
        if SIMPLIFIED_RETRY:
            alt = try_simplified(client, ctx, norm_address, distinct_pins)
            if alt:
                sg = alt["g"]
                res.update(lat=sg["lat"], lng=sg["lng"], category=alt["cat"], match_classification=alt["cat"],
                           confidence_score=alt["score"], source_api="GEOCODING_API_SIMPLIFIED",
                           derivation_type=f"SIMPLIFIED_{sg['loc_type']}", processing_stage="STAGE_SIMPLIFIED_RETRY",
                           location_type=sg["loc_type"], geocode_location_type=sg["loc_type"],
                           formatted_address=sg["formatted_address"], verification="MATCH",
                           distance_m=None, simplified_query=alt["query"])
                flags[:] = [f for f in flags if f != "GEOCODE_UNVERIFIED"] + ["SIMPLIFIED_QUERY"]
                res["flags"] = flags

    res["recommended_geofence_m"] = (LOCALITY_GEOFENCE_M if res.get("category") == "LOCALITY_VERIFIED"
                                     else geofence_for_score(res["confidence_score"]))
    return res


def _poi_result(best: dict, g: dict, ver: dict) -> dict:
    place, ev = best["place"], best["ev"]
    loc = place["geometry"]["location"]
    name = (place.get("name") or "").strip()
    kind = {"LANDMARK_EXACT": "LANDMARK_PLACE_MATCH", "AREA_LEVEL": "AREA_PLACE_MATCH"}.get(
        best["cat"], "POI_PLACE_MATCH")
    return _blank_result(
        lat=loc["lat"], lng=loc["lng"], status="OK (PLACES_API_MATCH)", source_api="PLACES_API",
        derivation_type=f"{kind} ({name})" if name else kind, category=best["cat"],
        match_ratio=ev.ratio, location_type="POI", geocode_location_type=g["loc_type"],
        distance_m=round(best["d"]) if best["d"] is not None else None,
        confidence_score=best["score"])


# --------------------------------------------------------------------------
# Parallel row engine (shared by CSV and PostgreSQL modes)
# --------------------------------------------------------------------------
class RunTally:
    """Counters for one run; only ever touched by the main thread."""

    def __init__(self):
        self.saved = 0
        self.done = 0
        self.skipped_api = 0
        self.skipped_cache = 0
        self.review = 0
        self.categories = Counter()


def _process_unique(sanitized, client, stop, no_api=False):
    """Runs in a worker thread for ONE unique address. Never raises: it returns (kind, payload)
    and the main thread decides what to do, so a failure in one worker cannot kill the run."""
    if stop.is_set():
        return "STOPPED", None
    if no_api:
        return "OK", derive_coordinates_with_confidence(sanitized, client=None, no_api=True)
    try:
        return "OK", derive_coordinates_with_confidence(sanitized, client)
    except CacheMiss:
        return "CACHE_MISS", None
    except TransientApiError as e:
        return "TRANSIENT", str(e)
    except ApiAbort as e:
        stop.set()                                   # tell every other worker to stop starting new work
        return "ABORT", str(e)
    except Exception as e:                           # a bug or odd data in ONE address must not kill the run
        redact = getattr(client, "_redact", lambda x: str(x)) if client else str
        return "INTERNAL", (redact(f"{type(e).__name__}: {e}"), redact(traceback.format_exc(limit=3)))


def execute_rows(rows, address_col, client, workers, batch, flush, batch_size, tally, show_id, saved_note, no_api=False):
    """
    rows: list of (row_key, loan_no, original_address).
    Identical addresses are sent to the API once.
    Emits rows strictly in input order so output order is 100% deterministic and resume-safe.
    Raises ApiAbort / KeyboardInterrupt after the rows finished so far are in `batch`.
    """
    total = len(rows)

    def note(key, loan_no, line):
        tally.done += 1
        print(f"[{tally.done}/{total}] row {show_id(key)} [{loan_no}]: {line}")

    def emit(key, loan_no, original, sanitized, san_flags, res, line):
        row = build_row(key, loan_no, address_col, original, sanitized, res, san_flags)
        tally.categories[row["score_category"]] += 1
        tally.review += 1 if row["review_needed"] else 0
        batch.append(row)
        note(key, loan_no, line)
        if len(batch) >= batch_size:
            flush()
            print(saved_note())

    # Pre-clean all rows and find unique addresses
    cleaned_rows = []
    unique_addrs = {}
    for key, loan_no, original in rows:
        sanitized, san_flags = sanitize_address(original)
        cleaned_rows.append((key, loan_no, original, sanitized, san_flags))
        if sanitized:
            ckey = _normalize(sanitized)
            if ckey not in unique_addrs:
                unique_addrs[ckey] = sanitized

    stop = threading.Event()
    if hasattr(client, "stop_event"):
        client.stop_event = stop
    workers = max(1, int(workers or 1))
    if unique_addrs and not no_api:
        print(f"Processing {len(unique_addrs)} unique addresses with {workers} worker(s)")
    elif unique_addrs and no_api:
        print(f"Validating {len(unique_addrs)} unique addresses offline with {workers} worker(s)")

    pool = ThreadPoolExecutor(max_workers=workers, thread_name_prefix="geo")
    futures = {}
    try:
        # Submit all unique addresses
        for ckey, saddr in unique_addrs.items():
            futures[ckey] = pool.submit(_process_unique, saddr, client, stop, no_api)

        consecutive_api = consecutive_internal = 0
        seen_ckeys = set()

        # Iterate in exact input row order
        for key, loan_no, original, sanitized, san_flags in cleaned_rows:
            if not sanitized:
                res = _blank_result(status="Invalid/empty address", derivation_type="INVALID_INPUT",
                                    category="INVALID_INPUT")
                emit(key, loan_no, original, sanitized, san_flags, res, "invalid/empty address")
                continue

            ckey = _normalize(sanitized)
            fut = futures[ckey]
            kind, payload = fut.result()

            if kind == "STOPPED":
                continue
            if kind == "ABORT":
                raise ApiAbort(payload)
            if kind == "CACHE_MISS":
                tally.skipped_cache += 1
                note(key, loan_no, "not in cache, skipped (--cache-only)")
                continue
            if kind == "TRANSIENT":
                consecutive_api += 1
                tally.skipped_api += 1
                note(key, loan_no, f"API trouble ({payload}); row not saved, it will be retried next run")
                if consecutive_api >= MAX_CONSECUTIVE_ERRORS:
                    raise ApiAbort(f"{consecutive_api} addresses in a row failed because of API/network "
                                   f"errors (last: {payload}). Stopping; progress is saved.")
                continue
            if kind == "INTERNAL":
                consecutive_internal += 1
                msg, tb = payload
                print(f"INTERNAL ERROR {msg}\n{tb}")
                res = _blank_result(status=msg[:200], derivation_type=ERROR_DERIVATION,
                                    category="ERROR", flags=[ERROR_DERIVATION])
                emit(key, loan_no, original, sanitized, san_flags, res, f"INTERNAL ERROR {msg[:80]}")
                if consecutive_internal >= MAX_CONSECUTIVE_INTERNAL_ERRORS:
                    raise ApiAbort(f"{consecutive_internal} internal errors in a row; stopping.")
                continue

            consecutive_api = consecutive_internal = 0
            res = payload
            if ckey in seen_ckeys:
                line = "duplicate address -> reused"
            else:
                seen_ckeys.add(ckey)
                line = f"{res['confidence_score']} {res['category']}  {sanitized[:50]}"
            emit(key, loan_no, original, sanitized, san_flags, res, line)

    finally:
        stop.set()
        if sys.exc_info()[0] is not None:
            print("Stopping: waiting for requests already in flight to finish...")
        try:
            pool.shutdown(wait=True, cancel_futures=True)
        except TypeError:
            pool.shutdown(wait=True)


# --------------------------------------------------------------------------
# Output file handling
# --------------------------------------------------------------------------
class OutputLock:
    """Lock file so two runs cannot write the same output at once."""

    def __init__(self, output_path):
        self.path = output_path + ".lock"
        self.held = False

    def __enter__(self):
        try:
            fd = os.open(self.path, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
        except FileExistsError:
            raise LockError(f"'{self.path}' exists: another run is using this output file. "
                            f"If no run is active (it crashed), delete the .lock file and retry.")
        os.write(fd, str(os.getpid()).encode())
        os.close(fd)
        self.held = True
        return self

    def __exit__(self, *exc):
        if self.held:
            try:
                os.remove(self.path)
            except OSError:
                pass
        return False


def repair_truncated_tail(path) -> bool:
    """If the last line was only half-written (crash), cut it off. Returns True if repaired."""
    with open(path, "rb") as f:
        data = f.read()
    if not data or data.endswith(b"\n"):
        return False
    cut = data.rfind(b"\n")
    if cut == -1:
        return False
    with open(path, "r+b") as f:
        f.truncate(cut + 1)
    return True


def read_output(path):
    """(header, rows) of an existing output file."""
    with open(path, newline="", encoding="utf-8-sig") as f:
        reader = csv.reader(f)
        header = next(reader, None)
        rows = list(reader)
    return header, rows


def write_header(path):
    with open(path, "w", newline="", encoding="utf-8-sig") as f:
        csv.writer(f).writerow(OUTPUT_COLUMNS)
        f.flush()
        os.fsync(f.fileno())


def rewrite_without_errors(path) -> int:
    """Drop PROCESSING_ERROR rows so they are processed again. Returns how many were dropped."""
    header, rows = read_output(path)
    di = header.index("derivation_type")
    keep = [r for r in rows if len(r) == len(header) and r[di] != ERROR_DERIVATION]
    dropped = len(rows) - len(keep)
    tmp = path + ".tmp"
    with open(tmp, "w", newline="", encoding="utf-8-sig") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(keep)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)
    return dropped


def _cell(v):
    if v is None:
        return ""
    if isinstance(v, bool):
        return "YES" if v else "NO"
    if isinstance(v, float):
        return repr(round(v, 7)) if not float(v).is_integer() else str(int(v))
    return v


def append_rows(path, rows):
    if not rows:
        return
    with open(path, "a", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=OUTPUT_COLUMNS, extrasaction="ignore", restval="")
        w.writerows([{k: _cell(v) for k, v in r.items()} for r in rows])
        f.flush()
        os.fsync(f.fileno())


_REJECT_TEXT = {
    "AREA_TYPE": "it is an area or road, not a specific place",
    "NAME_MISMATCH": "its name does not match the address",
    "BARE_NAME": "its name is only a bare area/junction name",
    "GENERIC_OR_AREA_NAME": "its name is generic or just the area name",
    "WRONG_LOCALITY": "it is in a different locality",
    "FAR_FROM_GEOCODE": "it is too far from the geocoded point",
}


def _pairs(pairs, a_label="address", b_label="Google"):
    return ", ".join(f"'{a}' ({a_label}) vs '{b}' ({b_label})" for a, b in pairs)


def build_remarks(res: dict, flags) -> str:
    """One plain-language sentence or two per row: what was found, why the score, what to check."""
    flags = set(flags)
    der = res.get("derivation_type") or ""
    if der == "INVALID_INPUT":
        return "Address is empty or too short after cleaning; not geocoded."
    if der == ERROR_DERIVATION:
        return f"Processing error ({str(res.get('status'))[:120]}); run again with --retry-errors."

    under = res.get("underlying")
    score, cat = under if under else (res.get("confidence_score"), res.get("category"))
    place, d, lt = res.get("place_name"), res.get("distance_m"), res.get("geocode_location_type")
    fa = res.get("formatted_address") or ""
    parts = []

    if "DOUBLE_PINCODE" in flags or "MULTIPLE_PINCODES" in flags:
        pins = " and ".join(res.get("pins") or [])
        text = f"Multiple distinct pincodes ({pins}) in the address; address left unchanged, not geocoded to avoid inaccurate match."
        if under:
            text += f" Underlying result before this rule: {score} {cat}."
        parts.append(text)
    elif "SPELLING_ERROR" in flags or cat == "SPELLING_ERROR":
        suspected = res.get("suspected_misspelled_words") or ""
        suggestions = res.get("suggested_spelling_corrections") or ""
        if res.get("geocoding_api_called"):
            parts.append(f"Suspected spelling mistake in non-noun word: '{suspected}' (suggested: '{suggestions}'); "
                         f"the address was still sent to Google, so check the match.")
        else:
            parts.append(f"Suspected spelling mistake in non-noun word: '{suspected}' (suggested: '{suggestions}'); "
                         f"validation stopped without API calls.")
    elif "SPELLING_VARIANT" in flags:
        parts.append(f"Google spells '{res.get('suspected_misspelled_words')}' as "
                     f"'{res.get('suggested_spelling_corrections')}' (possible misspelling or alternate "
                     f"transliteration); the location was found, so the score is unchanged.")
    elif "SPELLING_UNCERTAIN" in flags or cat == "SPELLING_UNCERTAIN":
        suspected = res.get("suspected_misspelled_words") or ""
        parts.append(f"Uncertain spelling detected in non-noun word for '{suspected}'; flagged for manual review.")

    near = f" ({d} m from the geocode)" if d is not None else ""
    if cat == "ROOFTOP_EXACT":
        parts.append("Exact rooftop match; Google's address agrees with the input.")
    elif cat == "POI_EXACT":
        parts.append(f"Named place '{place}' appears in the address{near}.")
    elif cat == "LANDMARK_EXACT" and "ESTATE_NAME_MATCH" in flags:
        parts.append(f"The estate/building named in the address was found as '{place}'{near}; "
                     f"coordinates are that place's, not the exact unit inside it.")
    elif cat == "LANDMARK_EXACT":
        parts.append(f"Address is near the landmark '{place}'{near}; coordinates are the landmark's, not the house.")
    elif cat == "SPELLING_MISTAKE":
        if (place or res.get("typos")) and "SPELLING_ERROR" not in flags:
            parts.append(f"Spelling mistake: {_pairs(res.get('typos') or [], 'address', 'place name')}; "
                         f"matched place '{place}'{near}.")
    elif cat == "PARTIAL_MATCH":
        parts.append("Google matched only part of the address; house/street detail is not confirmed.")
    elif cat == "INTERPOLATED":
        parts.append("Street-level estimate (interpolated); exact house number not confirmed.")
    elif cat == "LOCALITY_VERIFIED":
        parts.append(f"Only the locality could be located: with house/plot numbers removed ('{res.get('simplified_query')}') "
                     f"Google returned a place in the same pincode whose name matches the address; the point is the "
                     f"locality centre, not the house.")
    elif cat == "STREET_LEVEL" and "SIMPLIFIED_QUERY" in flags:
        parts.append(f"Only the street was located, and only after dropping house/plot numbers "
                     f"('{res.get('simplified_query')}'); the location was confirmed by pincode and name.")
    elif cat == "STREET_LEVEL":
        parts.append("Only the street was located; no house-level match.")
    elif cat in ("LOW_CONFIDENCE", "INCOMPLETE_ADDRESS"):
        details = res.get("completeness_details")
        if details:
            subcat = details.get("subcat")
            cnt = len(details.get("major_words") or [])
            words_list = details.get("major_words") or []
            words_str = f" ({', '.join(words_list)})" if words_list else ""
            chars_cnt = details.get("length", 0)
            if subcat == "MISSING_PINCODE":
                parts.append("Incomplete address: missing 6-digit Indian postal pincode.")
            elif subcat == "TOO_FEW_WORDS":
                parts.append(f"Incomplete address: only {cnt} major word(s){words_str}; requires at least {MIN_MAJOR_WORDS} major words.")
            elif subcat == "ADDRESS_TOO_SHORT":
                parts.append(f"Incomplete address: address length ({chars_cnt} characters) is below the minimum threshold ({MIN_ADDRESS_CHARS} characters).")
            elif subcat == "TOO_SHORT_AND_FEW_WORDS":
                parts.append(f"Incomplete address: address is too short ({chars_cnt} chars) and contains only {cnt} major word(s){words_str}.")
            elif subcat == "MISSING_PIN_AND_FEW_WORDS":
                parts.append(f"Incomplete address: missing 6-digit pincode and contains only {cnt} major word(s){words_str}.")
            elif subcat == "MISSING_PIN_AND_TOO_SHORT":
                parts.append(f"Incomplete address: missing 6-digit pincode and address is too short ({chars_cnt} chars).")
            elif subcat == "ALL_CRITERIA_FAILED":
                parts.append(f"Incomplete address: failed all 3 completeness constraints (length: {chars_cnt} chars, {cnt} major word(s), missing 6-digit pincode).")
            else:
                parts.append(f"Incomplete address ({subcat}).")
        elif "GEOCODE_UNVERIFIED" in flags:
            parts.append(f"Google's result ('{fa[:80]}') disagrees with the input pincode/locality, so it is not trusted.")
        elif lt in ("APPROXIMATE", "GEOMETRIC_CENTER"):
            parts.append(f"Area-level match: only the area/locality was found ({lt}); "
                         f"no building, street or landmark matched.")
        else:
            parts.append("Area-level match: nothing specific enough could be matched.")
        if place and res.get("place_reject"):
            parts.append(f"Places returned '{place}' but it was rejected: "
                         f"{_REJECT_TEXT.get(res['place_reject'], res['place_reject'])}.")
    elif cat == "NOT_FOUND":
        parts.append("Google found no result for this address.")
    else:
        parts.append(f"Scored {score} ({cat}).")

    if res.get("typos") and cat != "SPELLING_MISTAKE":
        parts.append(f"Possible spelling difference with '{place}': {_pairs(res['typos'], 'address', 'place name')}.")
    if res.get("variants"):
        parts.append(f"Spelling variant vs Google's address: {_pairs(res['variants'])}.")
    if "PIN_MISMATCH" in flags or "PIN_MISMATCH_CORROBORATED" in flags:
        parts.append("The input pincode differs from Google's pincode for this point.")
    if "POI_PIN_MISMATCH" in flags:
        parts.append("The matched place's pincode differs from the input; score capped.")
    if "POI_GEOCODE_DISAGREE" in flags:
        parts.append("The matched place is more than 2 km from the geocode; score capped.")
    if "ADDRESS_TRUNCATED" in flags:
        parts.append("Address was very long and was shortened before geocoding.")
    if res.get("synonym_normalization_applied"):
        terms = res.get("normalized_terms") or ""
        parts.append(f"Synonym normalization applied ({terms}) before geocoding.")
    return " ".join(parts)


def build_row(idx, loan_no, address_col, original, sanitized, res, extra_flags):
    flags = list(dict.fromkeys(list(extra_flags) + list(res.get("flags") or [])))
    lat = round(res["lat"], 7) if res.get("lat") is not None else None
    lng = round(res["lng"], 7) if res.get("lng") is not None else None

    orig_str = re.sub(r"\s+", " ", str(original)).strip() if original is not None else ""
    san_str = sanitized or ""
    norm_str = res.get("normalized_address") or san_str or orig_str

    pins = res.get("pins") or []
    pin_str = res.get("pincode_list") or (", ".join(pins) if isinstance(pins, (list, set)) else str(pins))
    pin_cnt = res.get("pincode_count") if res.get("pincode_count") is not None else len(pins)

    addr_len = res.get("address_length") or len(san_str or orig_str)
    major_cnt = res.get("major_word_count", 0)

    # Ensure the score category is STRICTLY one of the 6 categories requested by user:
    # 1. Incomplete Address <= 10
    # 2. Double Pincode 11 - 20
    # 3. Spelling Mistake 21 - 30
    # 4. Synonyms & Short Forms 60 - 70
    # 5. POI Match 90 - 99
    # 6. EXACT MATCH 100
    score_raw = res.get("confidence_score")
    score_int = 0 if score_raw is None else int(score_raw)

    cat_raw = str(res.get("category") or res.get("derivation_type") or "").upper()
    if score_int >= 100 or "EXACT" in cat_raw:
        score_cat = "EXACT_MATCH"
    elif score_int >= 90 or "POI" in cat_raw:
        score_cat = "POI_MATCH"
    elif score_int >= 60 or any(k in cat_raw for k in ("SYNONYM", "VALID", "LANDMARK", "STREET", "PARTIAL")):
        score_cat = "SYNONYMS_AND_SHORT_FORMS"
    elif score_int >= 21 or "SPELL" in cat_raw:
        score_cat = "SPELLING_MISTAKE"
    elif score_int >= 11 or "PIN" in cat_raw:
        score_cat = "DOUBLE_PINCODE"
    else:
        score_cat = "INCOMPLETE_ADDRESS"

    match_cls = score_cat
    completeness = "INCOMPLETE" if score_cat == "INCOMPLETE_ADDRESS" else "COMPLETE"
    issue = res.get("address_issue_category") or ("INCOMPLETE_ADDRESS" if score_cat == "INCOMPLETE_ADDRESS" else "NONE")

    return {
        "input_row": idx,
        "soa_loan_no": loan_no,
        "address_column": address_col,
        "original_address": orig_str,
        "sanitized_address": san_str,
        "normalized_address": norm_str,
        "address_length": addr_len,
        "major_word_count": major_cnt,
        "pincode_list": pin_str,
        "pincode_count": pin_cnt,
        "address_completeness_status": completeness,
        "address_issue_category": issue,
        "spelling_error_detected": bool(res.get("spelling_error_detected")),
        "suspected_misspelled_words": res.get("suspected_misspelled_words") or "",
        "suggested_spelling_corrections": res.get("suggested_spelling_corrections") or "",
        "synonym_normalization_applied": bool(res.get("synonym_normalization_applied")),
        "normalized_terms": res.get("normalized_terms") or "",
        "processing_stage": res.get("processing_stage") or "",
        "confidence_score": res.get("confidence_score"),
        "match_classification": match_cls,
        "score_category": score_cat,
        "geocoding_api_called": bool(res.get("geocoding_api_called")),
        "places_api_called": bool(res.get("places_api_called")),
        "latitude": lat,
        "longitude": lng,
        "geocode_status": res.get("status"),
        "source_api": res.get("source_api"),
        "derivation_type": res.get("derivation_type"),
        "location_type": res.get("location_type"),
        "geocode_location_type": res.get("geocode_location_type"),
        "distance_between_apis_m": res.get("distance_m"),
        "name_match_ratio": res.get("match_ratio"),
        "place_name": res.get("place_name"),
        "place_types": res.get("place_types"),
        "recommended_geofence_radius_m": res.get("recommended_geofence_m"),
        "geocode_formatted_address": res.get("formatted_address"),
        "address_verification": res.get("verification"),
        "flags": ";".join(flags),
        "review_needed": bool(set(flags) & REVIEW_FLAGS),
        "remarks": build_remarks(res, flags),
        "script_version": SCRIPT_VERSION,
    }


# --------------------------------------------------------------------------
# Database helpers (PostgreSQL)
# --------------------------------------------------------------------------
class PostgresCache:
    """Stores the trimmed raw API answer per request in PostgreSQL, matching DiskCache interface."""

    def __init__(self, conn, schema="public", table="geocode_cache", max_age_days=DEFAULT_CACHE_MAX_AGE_DAYS,
                 owns_conn=False):
        self.conn = conn
        self.owns_conn = owns_conn                   # True: this cache has its own connection and closes it
        self._lock = threading.Lock()
        self.schema = schema
        self.table = table
        self.max_age_days = max_age_days if (max_age_days and max_age_days > 0) else None

    def get(self, key):
        with self._lock:
            cur = self.conn.cursor()
            try:
                if self.max_age_days is None:
                    cur.execute(f"SELECT response FROM {self.schema}.{self.table} WHERE key = %s;", (key,))
                else:
                    cur.execute(
                        f"SELECT response FROM {self.schema}.{self.table} "
                        f"WHERE key = %s AND saved_at >= CURRENT_TIMESTAMP - (%s || ' days')::INTERVAL;",
                        (key, str(int(self.max_age_days)))
                    )
                row = cur.fetchone()
                self.conn.commit()                   # do not leave a transaction open between reads
                if not row:
                    return None
                val = row[0]
                if isinstance(val, (dict, list)):
                    return val
                return json.loads(val)
            except Exception:
                try:
                    self.conn.rollback()             # a failed read must not poison later queries
                except Exception:
                    pass
                return None
            finally:
                cur.close()

    def set(self, key, data):
        from psycopg2.extras import Json
        with self._lock:
            cur = self.conn.cursor()
            try:
                cur.execute(f"""
                INSERT INTO {self.schema}.{self.table} (key, response, saved_at)
                VALUES (%s, %s, CURRENT_TIMESTAMP)
                ON CONFLICT (key) DO UPDATE SET
                    response = EXCLUDED.response,
                    saved_at = CURRENT_TIMESTAMP;
                """, (key, Json(data)))
                self.conn.commit()
            except Exception:
                try:
                    self.conn.rollback()
                except Exception:
                    pass
            finally:
                cur.close()

    def close(self):
        if self.owns_conn:
            try:
                self.conn.close()
            except Exception:
                pass


def load_env(env_path=None):
    """Load key-value pairs from .env into os.environ if not already set."""
    candidates = []
    if env_path:
        candidates.append(env_path)
    script_dir = os.path.dirname(os.path.abspath(__file__))
    candidates.extend([
        ".env",
        os.path.join(script_dir, ".env"),
        os.path.join(script_dir, "..", ".env"),
    ])
    for cand in candidates:
        if os.path.isfile(cand):
            try:
                with open(cand, encoding="utf-8-sig") as f:
                    for line in f:
                        line = line.strip()
                        if not line or line.startswith("#") or "=" not in line:
                            continue
                        if line.startswith("export "):
                            line = line[7:]
                        k, v = line.split("=", 1)
                        k, v = k.strip(), v.strip().strip("'\"")
                        os.environ.setdefault(k, v)
                return cand
            except Exception:
                pass
    return None


def ensure_db_tables(conn, schema: str, input_table: str, output_table: str, cache_table: str = "geocode_cache"):
    """Create output and cache tables in PostgreSQL if they do not already exist."""
    cur = conn.cursor()
    cur.execute(f"""
    CREATE SCHEMA IF NOT EXISTS {schema};

    CREATE TABLE IF NOT EXISTS {schema}.{cache_table} (
        key TEXT PRIMARY KEY,
        response JSONB NOT NULL,
        saved_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
    );
    CREATE INDEX IF NOT EXISTS idx_{cache_table}_saved_at ON {schema}.{cache_table}(saved_at);

    CREATE TABLE IF NOT EXISTS {schema}.{output_table} (
        id BIGSERIAL PRIMARY KEY,
        input_row INTEGER,
        soa_loan_no TEXT NOT NULL,
        address_column TEXT NOT NULL DEFAULT 'soa_current_address',
        original_address TEXT,
        sanitized_address TEXT,
        normalized_address TEXT,
        address_length INTEGER,
        major_word_count INTEGER,
        pincode_list TEXT,
        pincode_count INTEGER,
        address_completeness_status TEXT,
        address_issue_category TEXT,
        spelling_error_detected BOOLEAN,
        suspected_misspelled_words TEXT,
        suggested_spelling_corrections TEXT,
        synonym_normalization_applied BOOLEAN,
        normalized_terms TEXT,
        processing_stage TEXT,
        confidence_score INTEGER,
        match_classification TEXT,
        score_category TEXT,
        geocoding_api_called BOOLEAN,
        places_api_called BOOLEAN,
        latitude DOUBLE PRECISION,
        longitude DOUBLE PRECISION,
        geocode_status TEXT,
        source_api TEXT,
        derivation_type TEXT,
        location_type TEXT,
        geocode_location_type TEXT,
        distance_between_apis_m DOUBLE PRECISION,
        name_match_ratio DOUBLE PRECISION,
        place_name TEXT,
        place_types TEXT,
        recommended_geofence_radius_m INTEGER,
        geocode_formatted_address TEXT,
        address_verification TEXT,
        flags TEXT,
        review_needed BOOLEAN,
        remarks TEXT,
        script_version TEXT,
        processed_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
        CONSTRAINT uq_{output_table}_loan_col UNIQUE (soa_loan_no, address_column)
    );
    CREATE INDEX IF NOT EXISTS idx_{output_table}_loan_no ON {schema}.{output_table}(soa_loan_no);
    CREATE INDEX IF NOT EXISTS idx_{output_table}_score_cat ON {schema}.{output_table}(score_category);
    CREATE INDEX IF NOT EXISTS idx_{output_table}_review ON {schema}.{output_table}(review_needed);
    CREATE INDEX IF NOT EXISTS idx_{output_table}_derivation ON {schema}.{output_table}(derivation_type);
    CREATE INDEX IF NOT EXISTS idx_{output_table}_stage ON {schema}.{output_table}(processing_stage);
    CREATE INDEX IF NOT EXISTS idx_{output_table}_match_cls ON {schema}.{output_table}(match_classification);

    CREATE TABLE IF NOT EXISTS {schema}.{cache_table} (
        key TEXT PRIMARY KEY,
        response JSONB NOT NULL,
        saved_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
    );
    CREATE INDEX IF NOT EXISTS idx_{cache_table}_saved_at ON {schema}.{cache_table}(saved_at);
    """)

    # Migrate existing table columns if already created in earlier runs
    migration_columns = [
        ("normalized_address", "TEXT"),
        ("address_length", "INTEGER"),
        ("major_word_count", "INTEGER"),
        ("pincode_list", "TEXT"),
        ("pincode_count", "INTEGER"),
        ("address_completeness_status", "TEXT"),
        ("address_issue_category", "TEXT"),
        ("spelling_error_detected", "BOOLEAN"),
        ("suspected_misspelled_words", "TEXT"),
        ("suggested_spelling_corrections", "TEXT"),
        ("synonym_normalization_applied", "BOOLEAN"),
        ("normalized_terms", "TEXT"),
        ("processing_stage", "TEXT"),
        ("match_classification", "TEXT"),
        ("geocoding_api_called", "BOOLEAN"),
        ("places_api_called", "BOOLEAN"),
    ]
    for col_name, col_type in migration_columns:
        try:
            cur.execute(f"ALTER TABLE {schema}.{output_table} ADD COLUMN IF NOT EXISTS {col_name} {col_type};")
        except Exception:
            conn.rollback()

    conn.commit()
    cur.close()


def save_db_batch(conn, schema: str, output_table: str, batch: list):
    """Upsert a batch of processed rows into PostgreSQL."""
    if not batch:
        return
    from psycopg2 import extras
    cur = conn.cursor()
    cols = [
        "input_row", "soa_loan_no", "address_column", "original_address", "sanitized_address",
        "normalized_address",
        "address_length", "major_word_count", "pincode_list", "pincode_count",
        "address_completeness_status", "address_issue_category",
        "spelling_error_detected", "suspected_misspelled_words", "suggested_spelling_corrections",
        "synonym_normalization_applied", "normalized_terms",
        "processing_stage", "confidence_score", "match_classification", "score_category",
        "geocoding_api_called", "places_api_called",
        "latitude", "longitude", "geocode_status", "source_api", "derivation_type",
        "location_type", "geocode_location_type", "distance_between_apis_m",
        "name_match_ratio", "place_name", "place_types",
        "recommended_geofence_radius_m", "geocode_formatted_address", "address_verification",
        "flags", "review_needed", "remarks", "script_version"
    ]
    # Deduplicate within batch so PostgreSQL execute_values does not hit duplicate key in same query
    unique = {}
    for r in batch:
        unique[(str(r.get("soa_loan_no")), r.get("address_column"))] = r
    records = []
    for r in unique.values():
        rec = (
            r.get("input_row"),
            r.get("soa_loan_no"),
            r.get("address_column") or "soa_current_address",
            r.get("original_address") or "",
            r.get("sanitized_address") or "",
            r.get("normalized_address") or "",
            r.get("address_length") or 0,
            r.get("major_word_count") or 0,
            r.get("pincode_list") or "",
            r.get("pincode_count") or 0,
            r.get("address_completeness_status") or "COMPLETE",
            r.get("address_issue_category") or "NONE",
            bool(r.get("spelling_error_detected")),
            r.get("suspected_misspelled_words") or "",
            r.get("suggested_spelling_corrections") or "",
            bool(r.get("synonym_normalization_applied")),
            r.get("normalized_terms") or "",
            r.get("processing_stage") or "",
            r.get("confidence_score"),
            r.get("match_classification") or "",
            r.get("score_category"),
            bool(r.get("geocoding_api_called")),
            bool(r.get("places_api_called")),
            r.get("latitude"),
            r.get("longitude"),
            r.get("geocode_status"),
            r.get("source_api"),
            r.get("derivation_type"),
            r.get("location_type"),
            r.get("geocode_location_type"),
            r.get("distance_between_apis_m"),
            r.get("name_match_ratio"),
            r.get("place_name"),
            r.get("place_types"),
            r.get("recommended_geofence_radius_m"),
            r.get("geocode_formatted_address"),
            r.get("address_verification"),
            r.get("flags"),
            bool(r.get("review_needed")),
            r.get("remarks"),
            r.get("script_version") or SCRIPT_VERSION,
        )
        records.append(rec)

    cols_sql = ", ".join(cols)
    update_set = ", ".join([f"{c} = EXCLUDED.{c}" for c in cols if c not in ("soa_loan_no", "address_column")])
    update_set += ", processed_at = CURRENT_TIMESTAMP"
    insert_sql = f"""
    INSERT INTO {schema}.{output_table} ({cols_sql})
    VALUES %s
    ON CONFLICT (soa_loan_no, address_column) DO UPDATE SET
    {update_set};
    """
    extras.execute_values(cur, insert_sql, records, page_size=len(records))
    conn.commit()
    cur.close()


def _run_db(args, api_key, client_factory) -> int:
    """Run geocoding directly against PostgreSQL tables."""
    try:
        import psycopg2
    except ImportError:
        print("ERROR: psycopg2 is required for database mode. Install it with: pip install psycopg2-binary")
        return 1

    db_host = args.db_host or os.environ.get("DB_HOST", "13.200.150.31")
    db_port = args.db_port or int(os.environ.get("DB_PORT", 5432))
    db_name = args.db_name or os.environ.get("DB_NAME", "geo_fence_analysis")
    db_user = args.db_user or os.environ.get("DB_USER", "postgres")
    db_password = args.db_password or os.environ.get("DB_PASSWORD", "")
    db_schema = args.db_schema or os.environ.get("DB_SCHEMA", "public")
    input_table = args.input_table
    output_table = args.output_table
    address_col = args.address_col or "soa_current_address"
    loan_col = args.loan_col or "soa_loan_no"

    print(f"Connecting to PostgreSQL: {db_user}@{db_host}:{db_port}/{db_name} (schema: {db_schema})")
    try:
        conn = psycopg2.connect(
            host=db_host,
            port=db_port,
            dbname=db_name,
            user=db_user,
            password=db_password,
            connect_timeout=10
        )
    except Exception as e:
        print(f"ERROR: Cannot connect to PostgreSQL: {e}")
        return 1

    ensure_db_tables(conn, db_schema, input_table, output_table, args.cache_table)

    cur = conn.cursor()
    cur.execute("""
        SELECT column_name FROM information_schema.columns 
        WHERE table_schema = %s AND table_name = %s;
    """, (db_schema, output_table))
    out_cols = {r[0].lower() for r in cur.fetchall()}
    if out_cols and "soa_loan_no" not in out_cols:
        print(f"ERROR: Existing table {db_schema}.{output_table} has an incompatible schema (missing 'soa_loan_no').")
        print(f"Please specify a different output table name with --output-table, e.g. --output-table {output_table}_processed")
        cur.close()
        conn.close()
        return 1

    if args.retry_errors:
        cur.execute(f"DELETE FROM {db_schema}.{output_table} WHERE derivation_type = %s AND address_column = %s;",
                    (ERROR_DERIVATION, address_col))
        dropped = cur.rowcount
        conn.commit()
        if dropped > 0:
            print(f"--retry-errors: {dropped} previously failed rows removed from {output_table} and will be retried.")

    # Inspect input table columns to resolve loan_col, address_col, and row id expression
    cur.execute("""
        SELECT column_name FROM information_schema.columns 
        WHERE table_schema = %s AND table_name = %s;
    """, (db_schema, input_table))
    input_cols = {r[0].lower() for r in cur.fetchall()}
    if not input_cols:
        print(f"ERROR: Input table {db_schema}.{input_table} not found.")
        cur.close()
        conn.close()
        return 1

    # Auto-resolve loan column if not explicitly matching
    if loan_col.lower() not in input_cols:
        for cand in ("soa_loan_no", "soa_loan_number", "loan_number", "loan_agreement_no", "loan_no", "lan"):
            if cand in input_cols:
                print(f"Note: Loan column '{loan_col}' not found, using auto-detected '{cand}'.")
                loan_col = cand
                break

    if loan_col.lower() not in input_cols:
        print(f"ERROR: Loan column '{loan_col}' not found in {db_schema}.{input_table}. Available columns: {', '.join(sorted(input_cols))}")
        cur.close()
        conn.close()
        return 1

    if address_col.lower() not in input_cols:
        print(f"ERROR: Address column '{address_col}' not found in {db_schema}.{input_table}. Available columns: {', '.join(sorted(input_cols))}")
        cur.close()
        conn.close()
        return 1

    id_expr = "g.id" if "id" in input_cols else "ROW_NUMBER() OVER () AS id"
    order_clause = "ORDER BY g.id" if "id" in input_cols else f"ORDER BY g.{loan_col}"

    # Fetch pending rows (rows in input_table not yet in output_table for this address column)
    query = f"""
    SELECT {id_expr}, g.{loan_col}, g.{address_col}
    FROM {db_schema}.{input_table} g
    LEFT JOIN {db_schema}.{output_table} p
      ON g.{loan_col}::text = p.soa_loan_no AND p.address_column = %s
    WHERE p.soa_loan_no IS NULL
    {order_clause};
    """
    cur.execute(query, (address_col,))
    rows = cur.fetchall()
    total_pending = len(rows)

    if args.random:
        seed = args.seed if args.seed is not None else random.randrange(2 ** 32)
        random.Random(seed).shuffle(rows)
        print(f"Random sampling (seed = {seed}; add --seed {seed} to repeat this exact order)")
    if args.limit is not None:
        rows = rows[:max(0, args.limit)]
        print(f"Found {total_pending} pending rows; processing up to {len(rows)} {'random ' if args.random else ''}(limit = {args.limit})")
    else:
        print(f"Rows to process from {db_schema}.{input_table}: {len(rows)}")

    # ---- dry run ----------------------------------------------------------
    if args.dry_run:
        cleaned = [sanitize_address(r[2])[0] for r in rows]
        valid = [c for c in cleaned if c]
        unique = {_normalize(c) for c in valid}
        print(f"Dry run (DB mode): {len(valid)} usable addresses ({len(rows) - len(valid)} empty/invalid), "
              f"{len(unique)} unique.")
        print(f"Worst case without any cache: {len(unique) * 2} API calls "
              f"({len(unique)} Geocoding + up to {len(unique)} Places).")
        cur.close()
        conn.close()
        return 0

    cache = None
    if not args.no_cache and not getattr(args, "no_api", False):
        try:        # the cache gets its OWN connection so worker threads never touch the batch transaction
            cache_conn = psycopg2.connect(host=db_host, port=db_port, dbname=db_name, user=db_user,
                                          password=db_password, connect_timeout=10)
        except Exception as e:
            print(f"ERROR: Cannot open the cache connection to PostgreSQL: {e}")
            cur.close()
            conn.close()
            return 1
        cache = PostgresCache(cache_conn, db_schema, args.cache_table, args.cache_max_age_days, owns_conn=True)
        print(f"Using PostgreSQL cache table: {db_schema}.{args.cache_table}")
    if getattr(args, "no_api", False):
        client = None
    elif client_factory is not None:
        client = client_factory(args, cache)
    else:
        client = ApiClient(api_key, cache, region=args.region, cache_only=args.cache_only,
                           max_api_calls=args.max_api_calls, max_qps=args.max_qps)
    stats = getattr(client, "stats", {"api_calls": 0, "cache_hits": 0})

    def _sigterm(signum, frame):
        raise KeyboardInterrupt
    try:
        signal.signal(signal.SIGTERM, _sigterm)
    except (ValueError, AttributeError):
        pass

    batch: list = []
    tally = RunTally()
    exit_code = 0

    def flush_db():
        if batch:
            save_db_batch(conn, db_schema, output_table, batch)
            tally.saved += len(batch)
            batch.clear()

    try:
        execute_rows(rows, address_col, client, args.workers, batch, flush_db, args.batch_size, tally,
                     show_id=lambda k: k,
                     saved_note=lambda: f"   [saved {tally.saved} rows so far to PostgreSQL ({db_schema}.{output_table})]",
                     no_api=getattr(args, 'no_api', False))
    except ApiAbort as e:
        print(f"\nSTOPPED: {e}")
        exit_code = 1
    except KeyboardInterrupt:
        print("\nInterrupted; saving what is done to PostgreSQL.")
        exit_code = 130
    finally:
        flush_db()
        cur.close()
        conn.close()
        if cache is not None:
            cache.close()

    saved_total, categories, review = tally.saved, tally.categories, tally.review
    skipped_api, skipped_cache = tally.skipped_api, tally.skipped_cache
    print(f"\nDone. {saved_total} rows written to PostgreSQL -> {db_schema}.{output_table}")
    if categories:
        print("Categories: " + ", ".join(f"{k}={v}" for k, v in sorted(categories.items())))
    print(f"Rows flagged for review: {review}")
    if skipped_api:
        print(f"Not saved because of API/network errors (will be retried next run): {skipped_api}")
    if skipped_cache:
        print(f"Skipped because they are not in the cache (--cache-only): {skipped_cache}")
    print(f"API calls made: {stats.get('api_calls', 0)} | served from disk cache: {stats.get('cache_hits', 0)}")
    if getattr(args, "no_api", False):
        valid_cnt = categories.get("VALID_ADDRESS", 0) + categories.get("SYNONYM_NORMALIZED", 0)
        spell_cnt = categories.get("SPELLING_MISTAKE", 0) + categories.get("SPELLING_ERROR", 0)
        print("\n=== Pre-API Detection Summary ===")
        print(f"Total Rows Processed: {saved_total}")
        print(f"  * Valid Addresses (Ready for API): {valid_cnt}")
        print(f"    - Clean Complete: {categories.get('VALID_ADDRESS', 0)}")
        print(f"    - Synonym Normalized: {categories.get('SYNONYM_NORMALIZED', 0)}")
        print(f"  * Flagged / Pre-API Issues (No API Needed):")
        print(f"    - Incomplete Address (Stage 1): {categories.get('INCOMPLETE_ADDRESS', 0)}")
        print(f"    - Conflicting PIN Codes (Stage 2): {categories.get('DOUBLE_PINCODE', 0)}")
        print(f"    - Spelling Errors (Stage 3): {spell_cnt}")
        print(f"    - Empty / Invalid Input: {categories.get('INVALID_INPUT', 0)}")
        print(f"Total Flagged for Review: {review}")
        print("=================================\n")
    return exit_code


# --------------------------------------------------------------------------
# CLI / main
# --------------------------------------------------------------------------
def parse_arguments(argv=None):
    p = argparse.ArgumentParser(description="Geocode addresses; score confidence and geofence radius.")
    p.add_argument("--input", "-i", default=DEFAULT_INPUT_CSV, help=f"Input CSV (default: {DEFAULT_INPUT_CSV})")
    p.add_argument("--output", "-o", default=DEFAULT_OUTPUT_CSV, help=f"Output CSV (default: {DEFAULT_OUTPUT_CSV})")
    p.add_argument("--address-col", "-a", default=None, help="Address column (auto-detects soa_current_address / Addresses / address)")
    p.add_argument("--loan-col", "-l", default="soa_loan_no", help="Loan number column (default: soa_loan_no)")
    p.add_argument("--limit", "-n", type=int, default=None, help="Process at most N NEW rows this run")
    p.add_argument("--random", "-r", action="store_true", help="Pick rows in random order instead of file order (use with --limit)")
    p.add_argument("--sample", type=int, default=None, metavar="N",
                   help="Shortcut for --random --limit N: process N random rows that are not done yet")
    p.add_argument("--seed", type=int, default=None, help="Random seed for reproducible sampling (e.g. --seed 42)")
    p.add_argument("--no-api", "--pre-api-only", "--validate-only",
                   dest="no_api", action="store_true",
                   help="Run all pre-API validation stages (Stage 1 Incomplete, Stage 2 Conflicting PINs, "
                        "Stage 3 Spelling, Stage 4 Synonym) across all rows without making any Google API calls.")
    p.add_argument("--worker-mode", choices=["process", "thread"], default="thread",
                   help="Concurrency backend: 'process' (multiprocessing) or 'thread' (multithreading, default)")
    p.add_argument("--workers", "-w", type=int, default=DEFAULT_WORKERS,
                   help=f"Addresses processed at the same time (default {DEFAULT_WORKERS}; 1 = one at a time)")
    p.add_argument("--max-qps", type=float, default=DEFAULT_MAX_QPS,
                   help=f"Max Google requests per second across all workers (default {DEFAULT_MAX_QPS:g}; 0 = unlimited)")
    p.add_argument("--batch-size", "-b", type=int, default=20, help="Rows per save to CSV / PostgreSQL (default: 20)")
    p.add_argument("--region", default="in", help="Region bias for Google (default: in)")
    p.add_argument("--cache-db", default=DEFAULT_CACHE_DB, help=f"SQLite cache file (default: {DEFAULT_CACHE_DB})")
    p.add_argument("--no-cache", action="store_true", help="Disable the cache (every address hits the APIs)")
    p.add_argument("--cache-only", action="store_true",
                   help="Never call Google; re-score from the cache. Rows missing from the cache are skipped.")
    p.add_argument("--cache-max-age-days", type=int, default=DEFAULT_CACHE_MAX_AGE_DAYS,
                   help=f"Ignore cache rows older than this (default {DEFAULT_CACHE_MAX_AGE_DAYS}; 0 = never expire)")
    p.add_argument("--max-api-calls", type=int, default=None, help="Stop after this many API calls this run")
    p.add_argument("--retry-errors", action="store_true", help="Re-process rows previously saved as PROCESSING_ERROR")
    p.add_argument("--overwrite", action="store_true", help="Start a fresh output file (the old one is renamed, not deleted)")
    p.add_argument("--dry-run", action="store_true", help="Clean addresses and report counts; no API calls")

    # PostgreSQL Database mode arguments
    p.add_argument("--db", action="store_true", help="Run in PostgreSQL Database mode")
    p.add_argument("--db-host", default=None, help="Postgres host (default: from .env / DB_HOST)")
    p.add_argument("--db-port", type=int, default=None, help="Postgres port (default: from .env / DB_PORT or 5432)")
    p.add_argument("--db-name", default=None, help="Postgres database name (default: from .env / DB_NAME)")
    p.add_argument("--db-user", default=None, help="Postgres user (default: from .env / DB_USER)")
    p.add_argument("--db-password", default=None, help="Postgres password (default: from .env / DB_PASSWORD)")
    p.add_argument("--db-schema", default=None, help="Postgres schema (default: from .env / DB_SCHEMA or public)")
    p.add_argument("--input-table", default="geocoding", help="Postgres input table name (default: geocoding)")
    p.add_argument("--output-table", default="geocoding_processed", help="Postgres output table name (default: geocoding_processed)")
    p.add_argument("--cache-table", default="geocode_cache", help="Postgres cache table name (default: geocode_cache)")
    args = p.parse_args(argv)
    if args.workers < 1:
        p.error("--workers must be at least 1")
    if args.max_qps < 0:
        p.error("--max-qps cannot be negative")
    if args.sample is not None:
        args.random, args.limit = True, args.sample
    return args


def read_csv_safe(path):
    """Read a CSV as strings (keeps loan numbers intact); fall back to cp1252 if not UTF-8."""
    kw = dict(dtype=str, keep_default_na=False)
    try:
        return pd.read_csv(path, encoding="utf-8-sig", **kw)
    except UnicodeDecodeError:
        return pd.read_csv(path, encoding="cp1252", **kw)


def _detect_address_col(df, wanted):
    cols = {c.strip(): c for c in df.columns}
    if wanted:
        return cols.get(wanted.strip())
    for cand in ("soa_current_address", "Addresses", "address", "Address"):
        if cand in cols:
            return cols[cand]
    return None


def csv_main(argv=None, client_factory=None) -> int:
    load_env()
    args = parse_arguments(argv)
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(errors="replace")      # odd characters must not crash printing
        except (AttributeError, ValueError):
            pass

    # Database Mode
    if args.db or (args.input and args.input.lower() in ("db", "database", "postgres")):
        api_key = os.environ.get(API_KEY_ENV, "").strip()
        if client_factory is None and not args.cache_only and not args.dry_run and not getattr(args, "no_api", False) and not api_key:
            print(f"Error: set the {API_KEY_ENV} environment variable (or use --cache-only / --dry-run).")
            return 2
        return _run_db(args, api_key, client_factory)

    if not os.path.exists(args.input):
        print(f"Error: input file '{args.input}' not found.")
        return 2
    df = read_csv_safe(args.input)
    df.columns = [c.strip() for c in df.columns]
    total_records = len(df)
    print(f"Reading addresses from: {args.input}  ({total_records} rows)")

    address_col = _detect_address_col(df, args.address_col)
    if not address_col:
        print(f"Error: could not find the address column. Available columns: {list(df.columns)}")
        return 2
    loan_col = args.loan_col.strip() if args.loan_col and args.loan_col.strip() in df.columns else None
    addresses = df[address_col].tolist()
    loans = df[loan_col].tolist() if loan_col else [""] * total_records
    print(f"Using address column: '{address_col}'" + (f", loan column: '{loan_col}'" if loan_col else ""))

    # ---- dry run ----------------------------------------------------------
    if args.dry_run:
        cleaned = [sanitize_address(a)[0] for a in addresses]
        valid = [c for c in cleaned if c]
        unique = {_normalize(c) for c in valid}
        print(f"Dry run: {len(valid)} usable addresses ({total_records - len(valid)} empty/invalid), "
              f"{len(unique)} unique.")
        print(f"Worst case without any cache: {len(unique) * 2} API calls "
              f"({len(unique)} Geocoding + up to {len(unique)} Places).")
        return 0

    # ---- API key ----------------------------------------------------------
    api_key = os.environ.get(API_KEY_ENV, "").strip()
    if client_factory is None and not args.cache_only and not getattr(args, "no_api", False) and not api_key:
        print(f"Error: set the {API_KEY_ENV} environment variable (or use --cache-only / --dry-run).")
        return 2

    exit_code = 0
    try:
        with OutputLock(args.output):
            exit_code = _run(args, df, addresses, loans, address_col, loan_col, api_key, client_factory)
    except LockError as e:
        print(f"\nERROR: {e}")
        return 1
    return exit_code


def _run(args, df, addresses, loans, address_col, loan_col, api_key, client_factory) -> int:
    total_records = len(addresses)
    output_csv = args.output

    # ---- prepare the output file / resume --------------------------------
    if args.overwrite and os.path.exists(output_csv):
        backup = f"{output_csv}.bak-{datetime.now():%Y%m%d-%H%M%S}"
        os.replace(output_csv, backup)
        print(f"Existing output renamed to {backup}")
    processed_rows = set()
    if os.path.exists(output_csv):
        if repair_truncated_tail(output_csv):
            print("Note: removed a half-written last line from the existing output (previous run was cut off).")
        try:
            header, rows = read_output(output_csv)
        except (OSError, csv.Error, UnicodeDecodeError) as e:
            print(f"\nERROR: cannot read existing output '{output_csv}': {e}")
            return 1
        if header != OUTPUT_COLUMNS:
            print(f"\nERROR: existing output '{output_csv}' was written with a different column layout "
                  f"(an older version of the script).\nNothing was processed or changed. "
                  f"Use a new --output file name, or pass --overwrite (the old file is renamed, not deleted).")
            return 1
        if args.retry_errors:
            dropped = rewrite_without_errors(output_csv)
            print(f"--retry-errors: {dropped} previously failed rows will be processed again")
            header, rows = read_output(output_csv)
        ci = header.index("input_row")
        for r in rows:
            if len(r) == len(header) and r[ci].strip().isdigit():
                processed_rows.add(int(r[ci]))
        print(f"Resuming: found {len(processed_rows)} already-processed rows")
    else:
        write_header(output_csv)

    todo = [i for i in range(total_records) if i not in processed_rows]
    if args.random:
        seed = args.seed if args.seed is not None else random.randrange(2 ** 32)
        random.Random(seed).shuffle(todo)
        print(f"Random sampling (seed = {seed}; add --seed {seed} to repeat this exact order)")
    if args.limit is not None:
        todo = todo[:max(0, args.limit)]
        print(f"Processing up to {len(todo)} new {'random ' if args.random else ''}rows (limit = {args.limit})")
    print(f"Rows to process: {len(todo)}")

    # ---- client ------------------------------------------------------------
    cache = None
    if not args.no_cache and not getattr(args, "no_api", False):
        cache = DiskCache(args.cache_db, args.cache_max_age_days)
        print(f"Using disk cache: {args.cache_db}")
    if getattr(args, "no_api", False):
        client = None
    elif client_factory is not None:
        client = client_factory(args, cache)
    else:
        client = ApiClient(api_key, cache, region=args.region, cache_only=args.cache_only,
                           max_api_calls=args.max_api_calls, max_qps=args.max_qps)
    stats = getattr(client, "stats", {"api_calls": 0, "cache_hits": 0})

    def _sigterm(signum, frame):
        raise KeyboardInterrupt
    try:
        signal.signal(signal.SIGTERM, _sigterm)
    except (ValueError, AttributeError):
        pass

    batch: list = []
    tally = RunTally()
    exit_code = 0

    def flush():
        if batch:
            append_rows(output_csv, batch)
            tally.saved += len(batch)
            batch.clear()

    try:
        execute_rows([(i, loans[i], addresses[i]) for i in todo], address_col, client, args.workers,
                     batch, flush, args.batch_size, tally, show_id=lambda k: k + 1,
                     saved_note=lambda: f"   [saved {tally.saved} rows so far]",
                     no_api=getattr(args, 'no_api', False))
    except ApiAbort as e:
        print(f"\nSTOPPED: {e}")
        exit_code = 1
    except KeyboardInterrupt:
        print("\nInterrupted; saving what is done.")
        exit_code = 130
    finally:
        flush()
        if cache is not None:
            cache.close()

    saved_total, categories, review = tally.saved, tally.categories, tally.review
    skipped_api, skipped_cache = tally.skipped_api, tally.skipped_cache
    print(f"\nDone. {saved_total} rows written this run -> {output_csv}")
    if categories:
        print("Categories: " + ", ".join(f"{k}={v}" for k, v in sorted(categories.items())))
    print(f"Rows flagged for review: {review}")
    if skipped_api:
        print(f"Not saved because of API/network errors (will be retried next run): {skipped_api}")
    if skipped_cache:
        print(f"Skipped because they are not in the cache (--cache-only): {skipped_cache}")
    print(f"API calls made: {stats.get('api_calls', 0)} | served from disk cache: {stats.get('cache_hits', 0)}")
    return exit_code


ENGINE_DOC = """
Geocode addresses, score how much each result can be trusted, and recommend a geofence radius.

INCOMPLETE ADDRESS = exactly 3 constraints (Stage 1, no API call)
  1. Total length       : the address must have at least MIN_ADDRESS_CHARS characters (40)
  2. Major words        : at least MIN_MAJOR_WORDS (3) major words
                          (a major word = 3+ characters, has a letter, not purely numeric, not a stopword)
  3. Pincode            : a 6-digit numeric pincode must be present ([1-9]\\d{5})
  An address that fails ANY of these is INCOMPLETE_ADDRESS (score 0-9) and is NOT sent to Google.
  Nothing else ever produces INCOMPLETE_ADDRESS: an address that passes all 3 is never labelled incomplete.

Pipeline per address
  1. Sanitize the text (strip junk, repeated phrases, stray tokens).
  Stage 1  Incomplete-address check (the 3 constraints above)           score 0-9,   no API
  Stage 2  Two or more DIFFERENT pincodes                               score 12/15, no API
  Stage 3  Offline spelling check against known non-noun words          FLAG ONLY - the row still goes to the API
  Stage 4  Synonym normalization (mandir -> temple, opp -> opposite), then Google Geocoding
  Stage 5  Google Places Text Search (biased to the geocode); each result is judged on its own:
           the address itself, a landmark the address mentions, or only an area / junction
  Stage 6  An exact rooftop match whose own address agrees with the input scores 100 at once
  Stage 3  (2.3) Spelling check = 1-keystroke typos of descriptor words and ordinary address vocabulary
           (near, opposite, behind, street, colony, society, apartment ...). Names of places are never
           typo targets offline. After Google answers, a name that is 1 keystroke from Google's own spelling
           gets the informational flag SPELLING_VARIANT (no score change).
  Stage 5c (2.2) A row that would score 31 (LOW_CONFIDENCE) gets up to 2 extra Geocoding calls with the
           house/plot numbers removed ("simplified query").  A result that Google places in the right
           pincode AND whose locality name matches scores LOCALITY_VERIFIED 38 (500 m), or 35 if it is a
           street.  Switch off with GEO_SIMPLIFIED_RETRY=0.
  Stage 5b (2.1) When Google only located a street / area and the address names an estate, society,
           complex, tower, etc. ("HIND IND ESTATE"), ONE extra Places search runs for that name
           plus the pincode.  A hit counts as LANDMARK_EXACT (capped at 80 -> 250 m): the estate is
           found, but the exact unit inside it is not.  Switch off with GEO_NAMED_PLACE_RETRY=0.

Offline-only (--no-api) scores are placeholders: 70 for a valid address, 60 when a synonym was normalized.

Score bands (the geofence radius follows the score):
No-API calls
  * Incomplete Address <= 10 (fails length < 15, words < 3, or missing PIN; empty = 0)   -> 2000 m (none at 0)
  * Double Pincode 11 - 20 (address contains two or more conflicting pincodes: 12/15)     -> 1500 m
  * Spelling Mistake (not short form included) 21 - 30 (typo on non-noun words; stops)   -> 1000 m

API Call
  * Synonyms (temple-mandir and short forms / abbreviations) 60 - 70                     -> 250 m
    (mandir->temple, opp->opposite, rd->road, apt->apartment; landmark / normalized match)
  * POI Match 90 - 99 (Places API premise match that IS the address)                     -> 100 m
  * EXACT MATCH 100 (Google exact rooftop match, address verified)                       -> 50 m
Every row also gets a plain-language `remarks` column.

Safety features
  * API key comes from the GOOGLE_API_KEY environment variable (or .env), never from the code, and
    is redacted from every message and output cell.
  * Retries with exponential backoff and jitter; bad key / quota exhaustion stop the run cleanly.
  * Rows that failed only because of a network / quota problem are NOT written, so the next run
    retries them automatically.
  * Output is appended batch by batch with fsync; a half-written last line is repaired on resume;
    a lock file stops two runs from writing the same output.
  * Persistent SQLite cache of raw API answers: re-running, resuming and changing the scoring cost
    no API calls.  --cache-only re-scores purely from the cache.
  * --max-api-calls puts a hard ceiling on spend for a run.
  * --workers N runs N addresses at the same time (threads: the work is waiting on Google, so threads
    give the same speed-up as processes while sharing one cache and one call budget).
    --max-qps keeps the combined request rate under Google's limit however many workers there are.
  * Identical addresses inside a run are sent to Google once and the result is reused.

Usage examples
  export GOOGLE_API_KEY=...                       (Windows: set GOOGLE_API_KEY=...)
  python geocode_valid_addresses_v2.py --input GEOCODING.csv --output out.csv --limit 20
  python geocode_valid_addresses_v2.py --input GEOCODING.csv --output out.csv --workers 8 --max-qps 20
  python geocode_valid_addresses_v2.py --input GEOCODING.csv --output out.csv --sample 100 --seed 42
  python geocode_valid_addresses_v2.py --input GEOCODING.csv --output out.csv --dry-run
  python geocode_valid_addresses_v2.py --input GEOCODING.csv --output rescored.csv --cache-only
"""


# ==========================================================================
# PART 2 - SOA follow-up runner (PostgreSQL)
# ==========================================================================
import logging

import psycopg2
from psycopg2 import extras
from dotenv import load_dotenv


logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s",
                    datefmt="%Y-%m-%d %H:%M:%S")
logger = logging.getLogger("MultiAddressGeocode")

load_dotenv()

DEFAULT_SCHEMA = "v3"
DEFAULT_INPUT_TABLE = "soa_followup_client_data_v3_short"
DEFAULT_CACHE_TABLE = "geocode_cache"
DEFAULT_BATCH_SIZE = 30

DEFAULT_ADDRESS_COLUMNS = [
    "soa_current_address_of_the_customer",
    "soa_employment_address",
    "soa_property_address",
]

PREFIX_MAP = {
    "soa_current_address_of_the_customer": "soa_current",
    "soa_employment_address": "soa_employment",
    "soa_property_address": "soa_property",
    "follow_selected_address": "follow_selected",
    "follow_new_address": "follow_new",
}

DISPLAY_LABELS = {
    "soa_current_address_of_the_customer": "Current",
    "soa_employment_address": "Employment",
    "soa_property_address": "Property",
    "follow_selected_address": "Selected",
    "follow_new_address": "New",
}

WIDE_ADDR_ATTRS = [
    ("original_address", "TEXT"),
    ("sanitized_address", "TEXT"),
    ("normalized_address", "TEXT"),
    ("address_length", "INTEGER"),
    ("major_word_count", "INTEGER"),
    ("pincode_list", "TEXT"),
    ("pincode_count", "INTEGER"),
    ("address_completeness_status", "TEXT"),
    ("address_issue_category", "TEXT"),
    ("spelling_error_detected", "BOOLEAN"),
    ("suspected_misspelled_words", "TEXT"),
    ("suggested_spelling_corrections", "TEXT"),
    ("synonym_normalization_applied", "BOOLEAN"),
    ("normalized_terms", "TEXT"),
    ("processing_stage", "TEXT"),
    ("confidence_score", "INTEGER"),
    ("match_classification", "TEXT"),
    ("score_category", "TEXT"),
    ("geocoding_api_called", "BOOLEAN"),
    ("places_api_called", "BOOLEAN"),
    ("latitude", "DOUBLE PRECISION"),
    ("longitude", "DOUBLE PRECISION"),
    ("geocode_status", "TEXT"),
    ("source_api", "TEXT"),
    ("derivation_type", "TEXT"),
    ("location_type", "TEXT"),
    ("geocode_location_type", "TEXT"),
    ("distance_between_apis_m", "DOUBLE PRECISION"),
    ("name_match_ratio", "DOUBLE PRECISION"),
    ("place_name", "TEXT"),
    ("place_types", "TEXT"),
    ("recommended_geofence_radius_m", "INTEGER"),
    ("geocode_formatted_address", "TEXT"),
    ("address_verification", "TEXT"),
    ("flags", "TEXT"),
    ("review_needed", "BOOLEAN"),
    ("remarks", "TEXT"),
]


def get_col_prefix(col: str) -> str:
    if col in PREFIX_MAP:
        return PREFIX_MAP[col]
    prefix = col
    if prefix.endswith("_address") and len(prefix) > 8:
        prefix = prefix[:-8]
    return prefix[:28]


def get_col_label(col: str) -> str:
    return DISPLAY_LABELS.get(col, get_col_prefix(col).replace("_", " ").title())


# Used only when --id-columns is not given: the first of these that exist in the input table.
ID_CANDIDATES = ["loan_number", "loan_agreement_no", "soa_loan_number", "soa_loan_no",
                 "loan_no", "loan_id", "agreement_no", "lan"]

_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,62}$")

OUTPUT_DB_COLUMNS = [
    "input_row", "soa_loan_no", "address_column", "original_address", "sanitized_address",
    "normalized_address", "address_length", "major_word_count", "pincode_list", "pincode_count",
    "address_completeness_status", "address_issue_category", "spelling_error_detected",
    "suspected_misspelled_words", "suggested_spelling_corrections", "synonym_normalization_applied",
    "normalized_terms", "processing_stage", "confidence_score", "match_classification",
    "score_category", "geocoding_api_called", "places_api_called", "latitude", "longitude",
    "geocode_status", "source_api", "derivation_type", "location_type", "geocode_location_type",
    "distance_between_apis_m", "name_match_ratio", "place_name", "place_types",
    "recommended_geofence_radius_m", "geocode_formatted_address", "address_verification",
    "flags", "review_needed", "remarks", "script_version",
]


# --------------------------------------------------------------------------
# Helpers
# --------------------------------------------------------------------------
def ident(name: str, what: str) -> str:
    """Only plain, valid SQL identifiers are accepted (max 63 characters, not starting with a digit)."""
    if not isinstance(name, str) or not _IDENT.match(name):
        raise ValueError(f"Invalid {what} '{name}': use letters, digits and underscores only "
                         f"(max 63 characters, not starting with a digit).")
    return name


PG_NAME_MAX = 63


def pg_name(name: str) -> str:
    """PostgreSQL silently cuts identifiers at 63 characters. Doing the same cut here gives the exact name the
    database would use, so IF NOT EXISTS keeps matching objects created by earlier runs."""
    return name[:PG_NAME_MAX]


def parse_columns(text, what: str) -> list:
    """'a, b,c' (or a list) -> ['a', 'b', 'c'], validated, no duplicates, order kept."""
    items = text if isinstance(text, (list, tuple)) else str(text or "").split(",")
    out = []
    for item in items:
        item = item.strip()
        if item and item not in out:
            out.append(ident(item, what))
    return out


def loan_expr(id_columns: list) -> str:
    """One loan identifier: the first non-blank of the id columns."""
    parts = [f"NULLIF(BTRIM({c}::text), '')" for c in id_columns]
    return parts[0] if len(parts) == 1 else "COALESCE(" + ", ".join(parts) + ")"


def db_settings() -> dict:
    missing = [k for k in ("DB_HOST", "DB_NAME", "DB_USER") if not os.getenv(k)]
    if missing:
        raise ValueError("Missing database settings: " + ", ".join(missing) +
                         ". Set them in the environment or a .env file.")
    return {
        "host": os.environ["DB_HOST"],
        "port": int(os.getenv("DB_PORT", "5432")),
        "dbname": os.environ["DB_NAME"],
        "user": os.environ["DB_USER"],
        "password": os.getenv("DB_PASSWORD", ""),
        "connect_timeout": 15,
    }


def get_db_connection():
    return psycopg2.connect(**db_settings())


def resolve_input_columns(conn, schema, table, address_columns, id_columns, extra_columns, order_by):
    """Checks that every column exists in the input table (a clear error lists the real columns) and
    picks the loan-id columns when none were given. Returns the id column list."""
    cur = conn.cursor()
    cur.execute("SELECT column_name FROM information_schema.columns "
                "WHERE table_schema = %s AND table_name = %s ORDER BY ordinal_position;", (schema, table))
    existing = [r[0] for r in cur.fetchall()]
    cur.close()
    conn.commit()
    if not existing:
        raise ValueError(f"Table {schema}.{table} was not found (or you cannot see it). "
                         f"Check --schema / --input-table.")
    have = {c.lower(): c for c in existing}

    resolved_id_columns = []
    if id_columns:
        for c in id_columns:
            cl = c.lower()
            if cl in have:
                resolved_id_columns.append(have[cl])
            elif f"soa_{cl}" in have:
                mapped = have[f"soa_{cl}"]
                logger.info("Loan id column '%s' mapped to '%s'", c, mapped)
                resolved_id_columns.append(mapped)
            elif cl.startswith("soa_") and cl[4:] in have:
                mapped = have[cl[4:]]
                logger.info("Loan id column '%s' mapped to '%s'", c, mapped)
                resolved_id_columns.append(mapped)
            else:
                raise ValueError(f"Loan id column '{c}' not found in {schema}.{table}. "
                                 f"Columns present: {', '.join(existing)}")
    else:
        for cand in ID_CANDIDATES:
            if cand in have:
                resolved_id_columns.append(have[cand])
                break
        if not resolved_id_columns:
            raise ValueError("Could not find a loan-id column. Pass --id-columns. "
                             f"Columns in {table}: {', '.join(existing)}")
        logger.info("Loan id column(s) auto-detected: %s (override with --id-columns)", ", ".join(resolved_id_columns))

    wanted = list(address_columns) + list(extra_columns) + ([order_by] if order_by else [])
    missing = [c for c in wanted if c.lower() not in have]
    if missing:
        raise ValueError(f"Column(s) not in {schema}.{table}: {', '.join(missing)}. "
                         f"Columns present: {', '.join(existing)}")
    return resolved_id_columns


# --------------------------------------------------------------------------
# Schema, tables and views
# --------------------------------------------------------------------------
def ensure_wide_table(conn, schema: str, output_table: str, cache_table: str, address_columns: list) -> list:
    """Creates wide table where loan_number is PRIMARY KEY. Returns ordered list of all column names."""
    cur = conn.cursor()
    cur.execute(f"""
    CREATE SCHEMA IF NOT EXISTS {schema};

    CREATE TABLE IF NOT EXISTS {schema}.{cache_table} (
        key TEXT PRIMARY KEY,
        response JSONB NOT NULL,
        saved_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
    );
    CREATE INDEX IF NOT EXISTS {pg_name(f'idx_{cache_table}_saved_at')} ON {schema}.{cache_table}(saved_at);
    """)

    col_defs = ["loan_number TEXT PRIMARY KEY"]
    all_cols = ["loan_number"]
    for col in address_columns:
        prefix = get_col_prefix(col)
        for attr, sql_type in WIDE_ADDR_ATTRS:
            cname = f"{prefix}_{attr}"
            col_defs.append(f"{cname} {sql_type}")
            all_cols.append(cname)
    col_defs.append("overall_review_needed BOOLEAN")
    all_cols.append("overall_review_needed")
    col_defs.append("script_version TEXT")
    all_cols.append("script_version")
    col_defs.append("processed_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP")
    all_cols.append("processed_at")

    create_sql = f"CREATE TABLE IF NOT EXISTS {schema}.{output_table} (\n    " + ",\n    ".join(col_defs) + "\n);"
    cur.execute(create_sql)

    # Ensure missing columns exist if table was already created
    for col in address_columns:
        prefix = get_col_prefix(col)
        for attr, sql_type in WIDE_ADDR_ATTRS:
            cname = f"{prefix}_{attr}"
            try:
                cur.execute(f"ALTER TABLE {schema}.{output_table} ADD COLUMN IF NOT EXISTS {cname} {sql_type};")
            except Exception:
                conn.rollback()

    idx_name = pg_name(f"idx_{output_table}_review")
    cur.execute(f"CREATE INDEX IF NOT EXISTS {idx_name} ON {schema}.{output_table}(overall_review_needed);")
    conn.commit()
    cur.close()
    return all_cols


def check_wide_output_table_compatibility(conn, schema: str, output_table: str) -> None:
    """If the output table already exists, verify it matches wide format schema (has loan_number)."""
    cur = conn.cursor()
    cur.execute("""
        SELECT column_name FROM information_schema.columns 
        WHERE table_schema = %s AND table_name = %s;
    """, (schema, output_table))
    cols = {r[0].lower() for r in cur.fetchall()}
    cur.close()
    if cols and "loan_number" not in cols:
        raise ValueError(
            f"Existing table {schema}.{output_table} has an incompatible schema "
            f"(missing 'loan_number' column).\n"
            f"Please specify a dedicated output table via --output-table "
            f"(e.g. --output-table {output_table}_wide)."
        )


def fetch_done_wide(conn, schema: str, output_table: str) -> set:
    """Returns set of loan_number values already in output_table."""
    cur = conn.cursor()
    cur.execute("""
        SELECT EXISTS (
            SELECT 1 FROM information_schema.tables 
            WHERE table_schema = %s AND table_name = %s
        );
    """, (schema, output_table))
    exists = cur.fetchone()[0]
    if not exists:
        cur.close()
        conn.commit()
        return set()
    cur.execute(f"SELECT loan_number FROM {schema}.{output_table};")
    done = {str(r[0]) for r in cur.fetchall()}
    cur.close()
    conn.commit()
    return done


def make_empty_col_record(prefix: str) -> dict:
    return {
        f"{prefix}_original_address": "",
        f"{prefix}_sanitized_address": "",
        f"{prefix}_normalized_address": "",
        f"{prefix}_address_length": 0,
        f"{prefix}_major_word_count": 0,
        f"{prefix}_pincode_list": "",
        f"{prefix}_pincode_count": 0,
        f"{prefix}_address_completeness_status": "INCOMPLETE",
        f"{prefix}_address_issue_category": "EMPTY_OR_INVALID_INPUT",
        f"{prefix}_spelling_error_detected": False,
        f"{prefix}_suspected_misspelled_words": "",
        f"{prefix}_suggested_spelling_corrections": "",
        f"{prefix}_synonym_normalization_applied": False,
        f"{prefix}_normalized_terms": "",
        f"{prefix}_processing_stage": "STAGE_CLEANING",
        f"{prefix}_confidence_score": 0,
        f"{prefix}_match_classification": "INCOMPLETE_ADDRESS",
        f"{prefix}_score_category": "INCOMPLETE_ADDRESS",
        f"{prefix}_geocoding_api_called": False,
        f"{prefix}_places_api_called": False,
        f"{prefix}_latitude": None,
        f"{prefix}_longitude": None,
        f"{prefix}_geocode_status": "EMPTY",
        f"{prefix}_source_api": None,
        f"{prefix}_derivation_type": "INCOMPLETE_ADDRESS",
        f"{prefix}_location_type": None,
        f"{prefix}_geocode_location_type": None,
        f"{prefix}_distance_between_apis_m": None,
        f"{prefix}_name_match_ratio": None,
        f"{prefix}_place_name": None,
        f"{prefix}_place_types": None,
        f"{prefix}_recommended_geofence_radius_m": None,
        f"{prefix}_geocode_formatted_address": None,
        f"{prefix}_address_verification": None,
        f"{prefix}_flags": "EMPTY_INPUT",
        f"{prefix}_review_needed": False,
        f"{prefix}_remarks": "Address is empty or not provided.",
    }


def map_col_record(prefix: str, row_data: dict) -> dict:
    out = {}
    for attr, _ in WIDE_ADDR_ATTRS:
        val = row_data.get(attr)
        if row_data.get("score_category") == "INCOMPLETE_ADDRESS":
            if attr == "address_completeness_status":
                val = "INCOMPLETE"
            elif attr == "address_issue_category" and not val:
                val = "EMPTY_OR_INVALID_INPUT"
        out[f"{prefix}_{attr}"] = val
    return out


class WideOutputWriter:
    """Upserts wide records (1 row per loan). One reconnect is attempted if connection dropped."""

    def __init__(self, schema: str, output_table: str, address_columns: list):
        self.schema = schema
        self.output_table = output_table
        self.address_columns = address_columns
        self.conn = get_db_connection()
        self.all_cols = ensure_wide_table(self.conn, schema, output_table, "geocode_cache", address_columns)

        cols_without_processed = [c for c in self.all_cols if c != "processed_at"]
        cols_str = ", ".join(cols_without_processed)
        update_set = ", ".join(f"{c} = EXCLUDED.{c}" for c in cols_without_processed if c != "loan_number")
        self.sql = (
            f"INSERT INTO {schema}.{output_table} ({cols_str}) VALUES %s "
            f"ON CONFLICT (loan_number) DO UPDATE SET {update_set}, processed_at = CURRENT_TIMESTAMP;"
        )

    def save(self, batch: list) -> None:
        if not batch:
            return
        unique = {str(r["loan_number"]): r for r in batch}
        records = []
        for r in unique.values():
            rec = tuple(r.get(c) for c in self.all_cols if c != "processed_at")
            records.append(rec)

        for attempt in (1, 2):
            try:
                cur = self.conn.cursor()
                extras.execute_values(cur, self.sql, records, page_size=len(records))
                self.conn.commit()
                cur.close()
                return
            except (psycopg2.OperationalError, psycopg2.InterfaceError) as e:
                if attempt == 2:
                    raise
                logger.warning("Database connection lost (%s); reconnecting once.", str(e).strip()[:120])
                self._reconnect()
            except psycopg2.Error:
                try:
                    self.conn.rollback()
                except psycopg2.Error:
                    pass
                raise

    def _reconnect(self) -> None:
        try:
            self.conn.close()
        except Exception:
            pass
        self.conn = get_db_connection()

    def close(self) -> None:
        try:
            self.conn.close()
        except Exception:
            pass


def execute_wide_loans(pending_loans: list, address_columns: list, client, workers: int,
                       writer: WideOutputWriter, batch_size: int, no_api: bool = False):
    """
    pending_loans: list of (orig_row_idx, loan_no, addrs_dict)
    address_columns: list of address column names
    """
    total_loans = len(pending_loans)
    unique_addrs = {}
    for _, loan_no, addrs in pending_loans:
        for col in address_columns:
            raw = addrs.get(col)
            if raw and str(raw).strip():
                san, san_flags = sanitize_address(raw)
                if san:
                    ckey = _normalize(san)
                    if ckey not in unique_addrs:
                        unique_addrs[ckey] = san

    stop = threading.Event()
    if hasattr(client, "stop_event"):
        client.stop_event = stop
    workers = max(1, int(workers or 1))
    if unique_addrs and not no_api:
        logger.info("Processing %d unique addresses across %d loans with %d worker(s)",
                    len(unique_addrs), total_loans, workers)
    elif unique_addrs and no_api:
        logger.info("Validating %d unique addresses offline across %d loans with %d worker(s)",
                    len(unique_addrs), total_loans, workers)

    pool = ThreadPoolExecutor(max_workers=workers, thread_name_prefix="geo_wide")
    futures = {}
    try:
        for ckey, saddr in unique_addrs.items():
            futures[ckey] = pool.submit(_process_unique, saddr, client, stop, no_api)

        batch = []
        saved_count = 0
        overall_review_count = 0
        cat_tallies = {col: Counter() for col in address_columns}

        for display_idx, (orig_row_idx, loan_no, addrs) in enumerate(pending_loans, start=1):
            wide_row = {"loan_number": loan_no}
            any_review = False
            summary_parts = []

            for col in address_columns:
                prefix = get_col_prefix(col)
                label = get_col_label(col)
                raw = addrs.get(col)
                if not raw or not str(raw).strip():
                    rec = make_empty_col_record(prefix)
                    wide_row.update(rec)
                    cat_tallies[col]["INCOMPLETE_ADDRESS"] += 1
                    summary_parts.append(f"{label}: 0 INCOMPLETE_ADDRESS")
                    continue

                san, san_flags = sanitize_address(raw)
                if not san:
                    blank = _blank_result(status="INCOMPLETE_ADDRESS", derivation_type="INCOMPLETE_ADDRESS",
                                         category="INCOMPLETE_ADDRESS", confidence_score=0)
                    row_data = build_row(orig_row_idx, loan_no, col, raw, san, blank, san_flags)
                    rec = map_col_record(prefix, row_data)
                    wide_row.update(rec)
                    cat_tallies[col]["INCOMPLETE_ADDRESS"] += 1
                    summary_parts.append(f"{label}: 0 INCOMPLETE_ADDRESS")
                    continue

                ckey = _normalize(san)
                fut = futures[ckey]
                kind, payload = fut.result()

                if kind == "ABORT":
                    raise ApiAbort(payload)
                elif kind == "INTERNAL":
                    msg, tb = payload
                    blank = _blank_result(status=msg[:200], derivation_type=ERROR_DERIVATION,
                                         category="ERROR", flags=[ERROR_DERIVATION])
                    row_data = build_row(orig_row_idx, loan_no, col, raw, san, blank, san_flags)
                elif kind in ("TRANSIENT", "CACHE_MISS", "STOPPED"):
                    blank = _blank_result(status=f"Skipped ({kind})", derivation_type=ERROR_DERIVATION,
                                         category="ERROR", flags=[kind])
                    row_data = build_row(orig_row_idx, loan_no, col, raw, san, blank, san_flags)
                else:
                    res = payload
                    row_data = build_row(orig_row_idx, loan_no, col, raw, san, res, san_flags)

                rec = map_col_record(prefix, row_data)
                wide_row.update(rec)
                cat = rec[f"{prefix}_score_category"]
                score = rec[f"{prefix}_confidence_score"]
                score_val = score if score is not None else 0
                fence = rec[f"{prefix}_recommended_geofence_radius_m"]
                fence_str = f" ({fence}m)" if fence else ""
                cat_tallies[col][cat] += 1
                if rec[f"{prefix}_review_needed"]:
                    any_review = True

                summary_parts.append(f"{label}: {score_val} {cat}{fence_str}")

            wide_row["overall_review_needed"] = any_review
            if any_review:
                overall_review_count += 1
            wide_row["script_version"] = SCRIPT_VERSION

            # Exactly 1 single line per loan number printed to console!
            print(f"[{display_idx}/{total_loans}] loan [{loan_no}]: {' | '.join(summary_parts)}")

            batch.append(wide_row)
            if len(batch) >= batch_size:
                writer.save(batch)
                saved_count += len(batch)
                batch.clear()
                print(f"   [saved {saved_count} loans so far to {writer.schema}.{writer.output_table}]")

        if batch:
            writer.save(batch)
            saved_count += len(batch)
            batch.clear()

        return saved_count, overall_review_count, cat_tallies
    finally:
        stop.set()
        try:
            pool.shutdown(wait=True, cancel_futures=True)
        except TypeError:
            pool.shutdown(wait=True)


# --------------------------------------------------------------------------
# Long / Normalized Schema, tables and views (Legacy / --format long)
# --------------------------------------------------------------------------
def ensure_tables(conn, schema: str, output_table: str, cache_table: str) -> None:
    names = {
        "cache_idx": pg_name(f"idx_{cache_table}_saved_at"),
        "uq": pg_name(f"uq_{output_table}_loan_col"),
        "loan": pg_name(f"idx_{output_table}_loan_no"),
        "col": pg_name(f"idx_{output_table}_address_col"),
        "score": pg_name(f"idx_{output_table}_score_cat"),
        "review": pg_name(f"idx_{output_table}_review"),
    }
    if len(set(names.values())) != len(names):
        raise ValueError(f"The table names are too long: PostgreSQL would give two of their indexes the same "
                         f"name. Use a shorter --output-table / --cache-table (about 45 characters at most).")
    cur = conn.cursor()
    cur.execute(f"""
    CREATE SCHEMA IF NOT EXISTS {schema};

    CREATE TABLE IF NOT EXISTS {schema}.{cache_table} (
        key TEXT PRIMARY KEY,
        response JSONB NOT NULL,
        saved_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
    );
    CREATE INDEX IF NOT EXISTS {names['cache_idx']} ON {schema}.{cache_table}(saved_at);

    CREATE TABLE IF NOT EXISTS {schema}.{output_table} (
        id BIGSERIAL PRIMARY KEY,
        input_row INTEGER,
        soa_loan_no TEXT NOT NULL,
        address_column TEXT NOT NULL,
        original_address TEXT,
        sanitized_address TEXT,
        normalized_address TEXT,
        address_length INTEGER,
        major_word_count INTEGER,
        pincode_list TEXT,
        pincode_count INTEGER,
        address_completeness_status TEXT,
        address_issue_category TEXT,
        spelling_error_detected BOOLEAN,
        suspected_misspelled_words TEXT,
        suggested_spelling_corrections TEXT,
        synonym_normalization_applied BOOLEAN,
        normalized_terms TEXT,
        processing_stage TEXT,
        confidence_score INTEGER,
        match_classification TEXT,
        score_category TEXT,
        geocoding_api_called BOOLEAN,
        places_api_called BOOLEAN,
        latitude DOUBLE PRECISION,
        longitude DOUBLE PRECISION,
        geocode_status TEXT,
        source_api TEXT,
        derivation_type TEXT,
        location_type TEXT,
        geocode_location_type TEXT,
        distance_between_apis_m DOUBLE PRECISION,
        name_match_ratio DOUBLE PRECISION,
        place_name TEXT,
        place_types TEXT,
        recommended_geofence_radius_m INTEGER,
        geocode_formatted_address TEXT,
        address_verification TEXT,
        flags TEXT,
        review_needed BOOLEAN,
        remarks TEXT,
        script_version TEXT,
        processed_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
        CONSTRAINT {names['uq']} UNIQUE (soa_loan_no, address_column)
    );

    CREATE INDEX IF NOT EXISTS {names['loan']} ON {schema}.{output_table}(soa_loan_no);
    CREATE INDEX IF NOT EXISTS {names['col']} ON {schema}.{output_table}(address_column);
    CREATE INDEX IF NOT EXISTS {names['score']} ON {schema}.{output_table}(score_category);
    CREATE INDEX IF NOT EXISTS {names['review']} ON {schema}.{output_table}(review_needed);
    """)
    conn.commit()
    cur.close()


def check_output_table_compatibility(conn, schema: str, output_table: str) -> None:
    """If the output table already exists, verify it matches the expected normalized schema (has soa_loan_no)."""
    cur = conn.cursor()
    cur.execute("""
        SELECT column_name FROM information_schema.columns 
        WHERE table_schema = %s AND table_name = %s;
    """, (schema, output_table))
    cols = {r[0].lower() for r in cur.fetchall()}
    cur.close()
    if cols and "soa_loan_no" not in cols:
        raise ValueError(
            f"Existing table {schema}.{output_table} has an incompatible schema "
            f"(missing 'soa_loan_no' column, e.g. it was created as a wide-format table).\n"
            f"Please specify a dedicated normalized output table via --output-table "
            f"(e.g. --output-table {output_table}_norm)."
        )


def view_name(output_table: str) -> str:
    name = f"vw_{output_table}_comparison"
    if len(name) > 63:
        trim_len = 63 - len("vw__comparison")
        name = f"vw_{output_table[:trim_len]}_comparison"
    return name


def comparison_view_sql(schema, input_table, output_table, address_columns, id_columns,
                        extra_columns, order_by) -> str:
    """One row per loan; for every address column: status, score, geofence, lat, lng, remarks."""
    select_parts, joins = [], []
    for i, col in enumerate(address_columns):
        a = f"a{i}"
        select_parts.append(
            f"{a}.address_completeness_status AS {col}_status, {a}.confidence_score AS {col}_score, "
            f"{a}.recommended_geofence_radius_m AS {col}_geofence_m, {a}.latitude AS {col}_lat, "
            f"{a}.longitude AS {col}_lng, {a}.remarks AS {col}_remarks")
        joins.append(f"LEFT JOIN {schema}.{output_table} {a} "
                     f"ON {a}.soa_loan_no = s.loan_no AND {a}.address_column = '{col}'")
    extras_sel = "".join(f", s.{c}" for c in extra_columns)
    extras_in = "".join(f", {c}" for c in extra_columns)
    expr = loan_expr(id_columns)
    return f"""
    CREATE OR REPLACE VIEW {schema}.{view_name(output_table)} AS
    SELECT s.loan_no AS loan_number{extras_sel},
           {', '.join(select_parts)}
    FROM (
        SELECT DISTINCT ON (loan_no) loan_no{extras_in}
        FROM (SELECT {expr} AS loan_no{extras_in}, {order_by or 'NULL'} AS _ord
              FROM {schema}.{input_table}) t
        WHERE loan_no IS NOT NULL
        ORDER BY loan_no, _ord DESC NULLS LAST
    ) s
    {' '.join(joins)};
    """


def ensure_view(conn, schema: str, sql: str, name: str) -> None:
    cur = conn.cursor()
    try:
        try:
            cur.execute(sql)
            conn.commit()
        except psycopg2.Error as first:
            conn.rollback()
            logger.info("View %s needs a rebuild (%s).", name, str(first).strip().splitlines()[0])
            cur.execute(f"DROP VIEW IF EXISTS {schema}.{name};")
            cur.execute(sql)
            conn.commit()
        logger.info("Comparison view ready: %s.%s", schema, name)
    except psycopg2.Error as e:
        conn.rollback()
        logger.warning("Could not create/replace view %s (%s). The data is unaffected; if another view depends "
                       "on it, drop that one first or rename the old view.", name, str(e).strip().splitlines()[0])
    finally:
        cur.close()


# --------------------------------------------------------------------------
# Reading loans / resume state
# --------------------------------------------------------------------------
def fetch_loans(conn, schema, input_table, address_columns, id_columns, order_by):
    """Returns (loans, total_input_rows).  loans = [(loan_no, {address_column: text}), ...] ordered by
    loan number.  For every column the most recent NON-BLANK address of each loan is taken, so blank
    cells and older follow-ups never hide a usable address."""
    expr = loan_expr(id_columns)
    cur = conn.cursor()
    cur.execute(f"SELECT COUNT(*) FROM {schema}.{input_table};")
    total_rows = cur.fetchone()[0]

    per_loan: dict = {}
    for col in address_columns:
        cur.execute(f"""
            SELECT DISTINCT ON (loan_no) loan_no, {col}
            FROM (SELECT {expr} AS loan_no, {col}, {order_by or 'NULL'} AS _ord
                  FROM {schema}.{input_table}) t
            WHERE loan_no IS NOT NULL AND NULLIF(BTRIM({col}::text), '') IS NOT NULL
            ORDER BY loan_no, _ord DESC NULLS LAST, {col};
        """)
        for loan_no, text in cur.fetchall():
            per_loan.setdefault(loan_no, {})[col] = str(text)
    cur.close()
    conn.commit()
    loans = sorted(per_loan.items(), key=lambda kv: kv[0])
    return loans, total_rows


def fetch_done(conn, schema: str, output_table: str) -> set:
    """(loan, column) pairs that are finished. Rows that ended in an internal error are NOT finished."""
    cur = conn.cursor()
    cur.execute(f"SELECT soa_loan_no, address_column FROM {schema}.{output_table} "
                f"WHERE derivation_type IS DISTINCT FROM %s;", (ERROR_DERIVATION,))
    done = {(r[0], r[1]) for r in cur.fetchall()}
    cur.close()
    conn.commit()
    return done


# --------------------------------------------------------------------------
# Writing (Long / Normalized Format)
# --------------------------------------------------------------------------
class OutputWriter:
    """Upserts batches. One reconnect is attempted if the connection dropped."""

    def __init__(self, schema: str, output_table: str):
        self.schema = schema
        self.output_table = output_table
        self.conn = get_db_connection()
        cols = ", ".join(OUTPUT_DB_COLUMNS)
        sets = ", ".join(f"{c} = EXCLUDED.{c}" for c in OUTPUT_DB_COLUMNS
                         if c not in ("soa_loan_no", "address_column"))
        self.sql = (f"INSERT INTO {schema}.{output_table} ({cols}) VALUES %s "
                    f"ON CONFLICT (soa_loan_no, address_column) DO UPDATE SET "
                    f"{sets}, processed_at = CURRENT_TIMESTAMP;")

    @staticmethod
    def _record(r: dict) -> tuple:
        def txt(k):
            return r.get(k) or ""
        return (
            r.get("input_row"), str(r.get("soa_loan_no")), r.get("address_column"),
            txt("original_address"), txt("sanitized_address"), txt("normalized_address"),
            r.get("address_length") or 0, r.get("major_word_count") or 0,
            txt("pincode_list"), r.get("pincode_count") or 0,
            r.get("address_completeness_status") or "COMPLETE",
            r.get("address_issue_category") or "NONE",
            bool(r.get("spelling_error_detected")),
            txt("suspected_misspelled_words"), txt("suggested_spelling_corrections"),
            bool(r.get("synonym_normalization_applied")), txt("normalized_terms"),
            txt("processing_stage"), r.get("confidence_score"), txt("match_classification"),
            r.get("score_category"), bool(r.get("geocoding_api_called")),
            bool(r.get("places_api_called")), r.get("latitude"), r.get("longitude"),
            r.get("geocode_status"), r.get("source_api"), r.get("derivation_type"),
            r.get("location_type"), r.get("geocode_location_type"),
            r.get("distance_between_apis_m"), r.get("name_match_ratio"), r.get("place_name"),
            r.get("place_types"), r.get("recommended_geofence_radius_m"),
            r.get("geocode_formatted_address"), r.get("address_verification"), r.get("flags"),
            bool(r.get("review_needed")), r.get("remarks"),
            r.get("script_version") or SCRIPT_VERSION,
        )

    def save(self, batch: list) -> None:
        if not batch:
            return
        unique = {}
        for r in batch:
            unique[(str(r.get("soa_loan_no")), r.get("address_column"))] = r
        records = [self._record(r) for r in unique.values()]
        for attempt in (1, 2):
            try:
                cur = self.conn.cursor()
                extras.execute_values(cur, self.sql, records, page_size=len(records))
                self.conn.commit()
                cur.close()
                return
            except (psycopg2.OperationalError, psycopg2.InterfaceError) as e:
                if attempt == 2:
                    raise
                logger.warning("Database connection lost (%s); reconnecting once.", str(e).strip()[:120])
                self._reconnect()
            except psycopg2.Error:
                try:
                    self.conn.rollback()
                except psycopg2.Error:
                    pass
                raise

    def _reconnect(self) -> None:
        try:
            self.conn.close()
        except Exception:
            pass
        self.conn = get_db_connection()

    def close(self) -> None:
        try:
            self.conn.close()
        except Exception:
            pass


def _fix_empty_rows(batch: list) -> None:
    """Unusable addresses are INCOMPLETE, not COMPLETE."""
    for r in batch:
        if r.get("score_category") == "INVALID_INPUT":
            r["address_completeness_status"] = "INCOMPLETE"
            r["address_issue_category"] = "EMPTY_OR_INVALID_INPUT"


# --------------------------------------------------------------------------
# Main run
# --------------------------------------------------------------------------
def build_work(loans: list, done: set, reprocess: bool, limit, address_columns: list):
    """Returns ({address_column: [(input_row, loan_no, address), ...]}, loans_with_work).
    Only non-blank addresses are present in `loans`, so nothing blank is ever queued."""
    pending = []
    for idx, (loan_no, addrs) in enumerate(loans, start=1):
        cols = [c for c in address_columns if c in addrs and (reprocess or (loan_no, c) not in done)]
        if cols:
            pending.append((idx, loan_no, addrs, cols))
    if limit is not None:
        pending = pending[:max(0, limit)]
    work = {c: [] for c in address_columns}
    for idx, loan_no, addrs, cols in pending:
        for c in cols:
            work[c].append((idx, loan_no, addrs[c]))
    return work, len(pending)


def run(args) -> int:
    started = time.time()
    schema = ident(args.schema, "schema")
    input_table = ident(args.input_table, "input table")
    fmt = getattr(args, "format", "wide")

    if args.output_table:
        output_table = ident(args.output_table, "output table")
    else:
        suffix = "wide_geocoded" if fmt == "wide" else "addresses_geocoded"
        cand = f"{input_table}_{suffix}"
        if len(cand) > 63:
            cand = f"{input_table[:63 - len(suffix) - 1]}_{suffix}"
        output_table = ident(cand, "output table")

    cache_table = ident(args.cache_table, "cache table")
    address_columns = parse_columns(args.address_columns, "address column")
    if not address_columns:
        raise ValueError("No address columns given.")
    id_columns = parse_columns(args.id_columns, "id column")
    extra_columns = parse_columns(args.view_extra_columns, "view column")
    order_by = ident(args.order_by, "order-by column") if args.order_by else None

    for col in address_columns:
        if "type" in col.lower():
            logger.warning("Column '%s' looks like a category (e.g. 'Residence'), not an address. Geocoding "
                           "labels gives meaningless scores; drop it with --address-columns if that is so.", col)

    api_key = os.environ.get(API_KEY_ENV, "").strip()
    needs_key = not (args.no_api or args.cache_only or args.dry_run)
    if needs_key and not api_key:
        print(f"Error: set the {API_KEY_ENV} environment variable, or use --no-api / --cache-only / --dry-run.")
        return 2

    conn = get_db_connection()
    try:
        id_columns = resolve_input_columns(conn, schema, input_table, address_columns, id_columns,
                                           extra_columns, order_by)
        loans, total_rows = fetch_loans(conn, schema, input_table, address_columns, id_columns, order_by)
        if fmt == "wide":
            check_wide_output_table_compatibility(conn, schema, output_table)
            ensure_wide_table(conn, schema, output_table, cache_table, address_columns)
            done = set() if args.reprocess else fetch_done_wide(conn, schema, output_table)
        else:
            check_output_table_compatibility(conn, schema, output_table)
            ensure_tables(conn, schema, output_table, cache_table)
            if not args.dry_run:
                ensure_view(conn, schema, comparison_view_sql(schema, input_table, output_table, address_columns,
                                                              id_columns, extra_columns, order_by),
                            view_name(output_table))
            done = set() if args.reprocess else fetch_done(conn, schema, output_table)
    finally:
        conn.close()

    logger.info("Input rows: %d | distinct loans with at least one address: %d", total_rows, len(loans))
    if not order_by and total_rows > len(loans):
        logger.info("  The table has several rows per loan. Pass --order-by <date/id column> so the MOST "
                    "RECENT non-blank address per loan is used (otherwise one is picked arbitrarily).")
    available = {c: sum(1 for _, a in loans if c in a) for c in address_columns}
    logger.info("Non-blank addresses per column: %s", ", ".join(f"{c}={n}" for c, n in available.items()))

    # Build work
    if fmt == "wide":
        pending_loans = []
        for idx, (loan_no, addrs) in enumerate(loans, start=1):
            if args.reprocess or loan_no not in done:
                pending_loans.append((idx, loan_no, addrs))
        if args.limit is not None:
            pending_loans = pending_loans[:max(0, args.limit)]
        logger.info("Already finished loans (skipped): %d | to process now: %d loans (Format: WIDE, 1 line per loan)",
                    len(done), len(pending_loans))

        if args.dry_run:
            unique = set()
            for _, _, addrs in pending_loans:
                for col in address_columns:
                    raw = addrs.get(col)
                    if raw:
                        s, _ = sanitize_address(raw)
                        if s:
                            unique.add(_normalize(s))
            n = len(unique)
            logger.info("Dry run (WIDE): %d loans, %d unique usable addresses. Cost without cache: %d API calls.",
                        len(pending_loans), n, n * 2)
            return 0

        if not pending_loans:
            logger.info("Nothing to do. All %d loans already processed. Use --reprocess to redo existing loans.", len(loans))
            return 0
    else:
        work, n_loans = build_work(loans, done, args.reprocess, args.limit, address_columns)
        n_addresses = sum(len(v) for v in work.values())
        logger.info("Already finished (skipped): %d | to process now: %d addresses in %d loans (Format: LONG)",
                    len(done), n_addresses, n_loans)

        if args.dry_run:
            unique = set()
            for rows in work.values():
                for _, _, raw in rows:
                    s, _ = sanitize_address(raw)
                    if s:
                        unique.add(_normalize(s))
            n = len(unique)
            logger.info("Dry run (LONG): %d unique usable addresses. Cost without cache: %d API calls.", n, n * 2)
            return 0

        if n_addresses == 0:
            logger.info("Nothing to do. Use --reprocess to redo existing rows.")
            return 0

    def _sigterm(signum, frame):
        raise KeyboardInterrupt
    try:
        signal.signal(signal.SIGTERM, _sigterm)
    except (ValueError, AttributeError):
        pass

    cache = None
    client = None
    exit_code = 0

    if not args.no_api:
        cache = PostgresCache(get_db_connection(), schema, cache_table,
                              args.cache_max_age_days, owns_conn=True)
        client = ApiClient(api_key, cache, region=args.region, cache_only=args.cache_only,
                           max_api_calls=args.max_api_calls, max_qps=args.max_qps)
        mode = "cache-only" if args.cache_only else f"live (QPS={args.max_qps}, max calls={args.max_api_calls or 'unlimited'})"
        logger.info("Google client ready: %s, %d worker(s).", mode, args.workers)
    else:
        logger.info("Offline validation mode (stages 1-4), %d worker(s).", args.workers)

    if fmt == "wide":
        writer = WideOutputWriter(schema, output_table, address_columns)
        try:
            saved_total, review_total, cat_tallies = execute_wide_loans(
                pending_loans, address_columns, client, args.workers, writer, args.batch_size, no_api=args.no_api
            )
        except ApiAbort as e:
            print(f"\nSTOPPED: {e}")
            exit_code = 1
        except KeyboardInterrupt:
            print("\nInterrupted; finished loans were saved.")
            exit_code = 130
        except psycopg2.Error as e:
            print(f"\nDATABASE ERROR: {str(e).strip()}")
            exit_code = 1
        finally:
            if cache is not None:
                cache.close()
            writer.close()

        logger.info("=" * 50)
        logger.info("Finished in %.1f s -> %s.%s (1 row per loan)", time.time() - started, schema, output_table)
        logger.info("Loans written this run: %d | flagged for review: %d", saved_total, review_total)
        for col, tally in cat_tallies.items():
            label = get_col_label(col)
            logger.info("[%s (%s)]", label, col)
            for cat, n in sorted(tally.items(), key=lambda kv: -kv[1]):
                logger.info("    - %-25s: %d", cat, n)
        if client is not None:
            logger.info("API calls made: %d | served from cache: %d",
                        client.stats.get("api_calls", 0), client.stats.get("cache_hits", 0))
        return exit_code
    else:
        # Long format execution
        writer = OutputWriter(schema, output_table)
        tallies: dict = {}
        try:
            for col in address_columns:
                rows = work[col]
                if not rows:
                    continue
                logger.info("=== %s: %d addresses ===", col, len(rows))
                tally = RunTally()
                tallies[col] = tally
                batch: list = []

                def flush(batch=batch, tally=tally):
                    if batch:
                        _fix_empty_rows(batch)
                        writer.save(batch)
                        tally.saved += len(batch)
                        batch.clear()

                try:
                    execute_rows(rows, col, client, args.workers, batch, flush, args.batch_size, tally,
                                 show_id=lambda k: k,
                                 saved_note=lambda tally=tally: f"   [saved {tally.saved} rows so far]",
                                 no_api=args.no_api)
                finally:
                    flush()
        except ApiAbort as e:
            print(f"\nSTOPPED: {e}")
            exit_code = 1
        except KeyboardInterrupt:
            print("\nInterrupted; finished rows were saved.")
            exit_code = 130
        except psycopg2.Error as e:
            print(f"\nDATABASE ERROR: {str(e).strip()}")
            exit_code = 1
        finally:
            if cache is not None:
                cache.close()
            writer.close()

        logger.info("=" * 50)
        logger.info("Finished in %.1f s -> %s.%s", time.time() - started, schema, output_table)
        total_saved = sum(t.saved for t in tallies.values())
        logger.info("Rows written this run: %d | flagged for review: %d",
                    total_saved, sum(t.review for t in tallies.values()))
        for col, t in tallies.items():
            logger.info("[%s]", col)
            for cat, n in sorted(t.categories.items(), key=lambda kv: -kv[1]):
                logger.info("    - %-25s: %d", cat, n)
        if client is not None:
            logger.info("API calls made: %d | served from cache: %d",
                        client.stats.get("api_calls", 0), client.stats.get("cache_hits", 0))
        return exit_code


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Multi-address geocoding pipeline for the SOA follow-up table.")
    p.add_argument("--schema", default=os.getenv("DB_SCHEMA", DEFAULT_SCHEMA))
    p.add_argument("--input-table", default=DEFAULT_INPUT_TABLE)
    p.add_argument("--output-table", default=None,
                   help="default: <input-table>_wide_geocoded (wide) or <input-table>_addresses_geocoded (long)")
    p.add_argument("--format", choices=["wide", "long"], default="wide",
                   help="output format: 'wide' (1 line/row per loan, all addresses side-by-side, default) or 'long' (normalized, 1 row per address)")
    p.add_argument("--cache-table", default=DEFAULT_CACHE_TABLE)
    p.add_argument("--address-columns", default=",".join(DEFAULT_ADDRESS_COLUMNS),
                   help="comma-separated columns to geocode (default: the three SOA address columns)")
    p.add_argument("--id-columns", default=None,
                   help="loan identifier column(s), first non-blank wins, e.g. loan_number,loan_agreement_no "
                        "(default: auto-detected, e.g. soa_loan_number)")
    p.add_argument("--order-by", default=None,
                   help="column that decides which follow-up row is the most recent (e.g. follow_id, created_at)")
    p.add_argument("--view-extra-columns", default="",
                   help="input columns to carry into the comparison view (long format only)")
    p.add_argument("--limit", type=int, default=None,
                   help="process at most N loans that still have unfinished addresses")
    p.add_argument("--workers", type=int, default=DEFAULT_WORKERS, help=f"parallel workers (default {DEFAULT_WORKERS})")
    p.add_argument("--max-qps", type=float, default=DEFAULT_MAX_QPS,
                   help=f"combined Google requests per second, 0 = no limit (default {DEFAULT_MAX_QPS})")
    p.add_argument("--max-api-calls", type=int, default=None, help="hard cap on Google calls for this run")
    p.add_argument("--batch-size", type=int, default=DEFAULT_BATCH_SIZE, help="loans saved per DB write (default 30)")
    p.add_argument("--region", default="in", help="Google region bias (default in)")
    p.add_argument("--cache-max-age-days", type=int, default=DEFAULT_CACHE_MAX_AGE_DAYS,
                   help="ignore cache rows older than this; 0 = never expire")
    p.add_argument("--reprocess", action="store_true", help="redo addresses/loans that are already in the output table")
    p.add_argument("--dry-run", action="store_true", help="count work and worst-case API calls; change nothing")
    mode = p.add_mutually_exclusive_group()
    mode.add_argument("--no-api", action="store_true", help="offline validation & scoring only (0 API calls)")
    mode.add_argument("--cache-only", action="store_true", help="re-score from the cache only (0 API calls)")
    return p


def soa_main() -> int:
    args = build_parser().parse_args()
    if args.workers < 1 or args.batch_size < 1:
        print("Error: --workers and --batch-size must be at least 1.")
        return 2
    try:
        return run(args)
    except ValueError as e:                              # bad identifier / missing columns / DB settings
        print(f"Error: {e}")
        return 2
    except psycopg2.Error as e:
        print(f"Database error: {str(e).strip()}")
        return 1


# --------------------------------------------------------------------------
# Entry point
# --------------------------------------------------------------------------
def entry() -> int:
    """`... csv <engine options>` runs the engine's CSV mode; anything else runs the SOA pipeline."""
    if len(sys.argv) > 1 and sys.argv[1] == "csv":
        del sys.argv[1]
        return csv_main()
    return soa_main()


if __name__ == "__main__":
    sys.exit(entry())
