from __future__ import annotations

import json
from functools import lru_cache
from pathlib import Path
from typing import Dict, List

from opencc import OpenCC

BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data"
COUNTRY_CODES_PATH = DATA_DIR / "iso_country_codes.json"
COUNTRY_CODES_ZH_PATH = DATA_DIR / "iso_country_codes_zh.json"
APPLE_STOREFRONTS_PATH = DATA_DIR / "apple_storefronts.json"


@lru_cache(maxsize=1)
def load_country_codes() -> Dict[str, str]:
    """Return mapping of ISO 3166 alpha-2 code (lowercase) to country name."""
    if not COUNTRY_CODES_PATH.exists():
        raise FileNotFoundError(f"Missing country code dataset: {COUNTRY_CODES_PATH}")
    with COUNTRY_CODES_PATH.open("r", encoding="utf-8") as file:
        codes = json.load(file)
    # Normalize to lowercase keys to simplify lookups
    return {code.lower(): name for code, name in codes.items()}


@lru_cache(maxsize=1)
def load_country_codes_zh() -> Dict[str, str]:
    if not COUNTRY_CODES_ZH_PATH.exists():
        raise FileNotFoundError(f"Missing Chinese country code dataset: {COUNTRY_CODES_ZH_PATH}")
    with COUNTRY_CODES_ZH_PATH.open("r", encoding="utf-8") as file:
        codes = json.load(file)
    converter = OpenCC("t2s")
    return {code.lower(): converter.convert(name) for code, name in codes.items()}


def get_country_names(country_code: str) -> str:
    """Return the human readable name for a given ISO country code."""
    return load_country_codes().get(country_code.lower(), country_code.upper())


def get_country_names_zh(country_code: str) -> str:
    return load_country_codes_zh().get(country_code.lower(), country_code.upper())


@lru_cache(maxsize=1)
def load_storefront_codes() -> List[str]:
    """Return Apple-supported storefront codes only."""
    if not APPLE_STOREFRONTS_PATH.exists():
        raise FileNotFoundError(f"Missing Apple storefront dataset: {APPLE_STOREFRONTS_PATH}")
    with APPLE_STOREFRONTS_PATH.open("r", encoding="utf-8") as file:
        payload = json.load(file)
    if isinstance(payload, list):
        return sorted({code.lower() for code in payload if isinstance(code, str)})
    entries = payload.get("data", [])
    codes = [entry.get("code", "").lower() for entry in entries if entry.get("code")]
    return sorted({code for code in codes if code})


@lru_cache(maxsize=1)
def get_all_country_codes() -> tuple[str, ...]:
    """Return a tuple of all available ISO country codes shipped with the app."""
    storefront_codes = load_storefront_codes()
    if storefront_codes:
        return tuple(storefront_codes)
    return tuple(sorted(load_country_codes().keys()))
