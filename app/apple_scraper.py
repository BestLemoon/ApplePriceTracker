from __future__ import annotations

import asyncio
import logging
import random
import statistics
import time
from collections import Counter, defaultdict
from dataclasses import dataclass
from typing import Dict, Iterable, List, Optional, Tuple
from urllib.parse import parse_qs

import httpx

from .config import get_all_country_codes, get_country_names, get_country_names_zh

# Simple in-memory cache for recent results
_result_cache: Dict[str, Tuple[float, Dict[str, object]]] = {}
CACHE_TTL = 300.0  # 5 minutes cache

logger = logging.getLogger(__name__)

APPLE_APP_URL_TEMPLATE = "https://apps.apple.com/{country}/app/id{app_id}"
APPLE_API_URL_TEMPLATE = "https://amp-api-edge.apps.apple.com/v1/catalog/{country}/apps/{app_id}"
APPLE_MEDIA_API_TOKEN = (
    "eyJhbGciOiJFUzI1NiIsInR5cCI6IkpXVCIsImtpZCI6IlU4UlRZVjVaRFMifQ."
    "eyJpc3MiOiI3TktaMlZQNDhaIiwiaWF0IjoxNzYyMjA4NTM1LCJleHAiOjE3Njk0NjYxMzUs"
    "InJvb3RfaHR0cHNfb3JpZ2luIjpbImFwcGxlLmNvbSJdfQ."
    "WlzTtQi3vqVVcYUfRzXBSYEfvOMAFjcEhMuBPiS2gGqDEh5nPswnPkQ_H69FeXKjFsnCHahjSHVtojhNwNVU_g"
)
USER_AGENTS = [
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/129.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.4 Safari/605.1.15",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/130.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 14_1) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.1 Safari/605.1.15",
]
DEFAULT_CONCURRENCY = 3  # Balanced for speed and reliability
REQUEST_TIMEOUT = httpx.Timeout(30.0, connect=10.0)
MAX_RETRIES = 3  # Reduced retries, fail faster
INITIAL_BACKOFF = 1.5
MAX_BACKOFF = 20.0
REQUEST_THROTTLE_INTERVAL = 0.5  # Faster than before
REQUEST_THROTTLE_JITTER = 0.3
APPLE_API_INCLUDE = "top-in-apps"
# Batch processing settings
BATCH_SIZE = 20  # Process countries in batches
BATCH_DELAY = 2.0  # Delay between batches to avoid sustained rate limits


@dataclass
class OfferPrice:
    country_code: str
    country_name: str
    country_name_zh: str
    localized_name: Optional[str]
    description: Optional[str]
    currency_code: str
    price: float
    price_string: str
    price_formatted: Optional[str]
    buy_params: str
    is_subscription: bool
    subscription_period: Optional[str]
    offer_name: Optional[str]
    canonical_id: str
    subscription_group_id: Optional[str]
    subscription_group_name: Optional[str]
    app_id: str
    rmb_price: Optional[float] = None
    rmb_rate: Optional[float] = None


@dataclass
class CountryResult:
    country_code: str
    success: bool
    offers: List[OfferPrice]
    status_code: Optional[int] = None
    error: Optional[str] = None
    error_type: Optional[str] = None  # "not_available", "retry_failed", "other"


class AdaptiveRateLimiter:
    """Dynamically adjust request rate based on 429 responses."""
    
    def __init__(self, initial_interval: float = REQUEST_THROTTLE_INTERVAL):
        self.interval = initial_interval
        self.min_interval = 0.2
        self.max_interval = 2.0
        self.recent_429_count = 0
        self.lock = asyncio.Lock()
    
    async def wait(self):
        """Wait before making next request."""
        async with self.lock:
            jitter = random.uniform(0, REQUEST_THROTTLE_JITTER)
            await asyncio.sleep(self.interval + jitter)
    
    def on_success(self):
        """Gradually speed up on success."""
        self.recent_429_count = max(0, self.recent_429_count - 1)
        if self.recent_429_count == 0:
            # Speed up by 10%
            self.interval = max(self.min_interval, self.interval * 0.9)
    
    def on_429(self):
        """Slow down immediately on 429."""
        self.recent_429_count += 1
        # Slow down by 50%
        self.interval = min(self.max_interval, self.interval * 1.5)
        logger.info("Rate limiter adjusted: interval now %.2fs due to 429", self.interval)


def get_random_user_agent() -> str:
    """Get a random user agent to avoid detection."""
    return random.choice(USER_AGENTS)


async def fetch_exchange_rates(base_currency: str = "CNY") -> Dict[str, float]:
    """Fetch conversion rates relative to the base currency."""
    url = f"https://open.er-api.com/v6/latest/{base_currency}"
    async with httpx.AsyncClient(timeout=REQUEST_TIMEOUT, headers={"User-Agent": get_random_user_agent()}) as client:
        response = await client.get(url)
        response.raise_for_status()
        payload = response.json()
    if payload.get("result") != "success":
        raise RuntimeError(f"Exchange rate API error: {payload}")
    rates: Dict[str, float] = payload.get("rates", {})
    return rates


def _build_api_headers(country_code: str, app_id: str) -> Dict[str, str]:
    storefront = country_code.lower()
    return {
        "Authorization": f"Bearer {APPLE_MEDIA_API_TOKEN}",
        "Origin": "https://apps.apple.com",
        "Referer": APPLE_APP_URL_TEMPLATE.format(country=storefront, app_id=app_id),
        "Accept": "application/json",
        "Accept-Language": f"en-{country_code.upper()},en;q=0.8",
        "Accept-Encoding": "gzip, deflate, br",
        "User-Agent": get_random_user_agent(),
    }


def _extract_description(raw_value: object) -> Optional[str]:
    if isinstance(raw_value, dict):
        standard = raw_value.get("standard")
        if isinstance(standard, str):
            return standard.strip() or None
    if isinstance(raw_value, str):
        return raw_value.strip() or None
    return None


def parse_api_offers(
    entries: List[dict],
    country_code: str,
    app_id: str,
) -> List[OfferPrice]:
    offers: List[OfferPrice] = []
    country_name = get_country_names(country_code)
    country_name_zh = get_country_names_zh(country_code)

    for item in entries:
        attributes = item.get("attributes") or {}
        localized_name = attributes.get("name")
        description = _extract_description(attributes.get("description"))
        is_subscription = bool(attributes.get("isSubscription"))
        base_offer_name = attributes.get("offerName")
        subscription_group_id = attributes.get("subscriptionFamilyId")
        subscription_group_name = attributes.get("subscriptionFamilyName")
        item_identifier = item.get("id")

        for offer in attributes.get("offers") or []:
            price = offer.get("price")
            currency_code = offer.get("currencyCode")
            if price is None or currency_code is None:
                continue

            buy_params = offer.get("buyParams") or ""
            params = parse_qs(buy_params)
            canonical_id = params.get("salableAdamId", [item_identifier])[0]
            if not canonical_id:
                canonical_id = base_offer_name or localized_name or "unknown"

            offers.append(
                OfferPrice(
                    country_code=country_code,
                    country_name=country_name,
                    country_name_zh=country_name_zh,
                    localized_name=localized_name,
                    description=description,
                    currency_code=currency_code,
                    price=float(price),
                    price_string=offer.get("priceString"),
                    price_formatted=offer.get("priceFormatted"),
                    buy_params=buy_params,
                    is_subscription=is_subscription,
                    subscription_period=offer.get("recurringSubscriptionPeriod"),
                    offer_name=base_offer_name,
                    canonical_id=canonical_id,
                    subscription_group_id=subscription_group_id,
                    subscription_group_name=subscription_group_name,
                    app_id=app_id,
                )
            )

    return offers


async def fetch_country_page(
    client: httpx.AsyncClient, 
    app_id: str, 
    country_code: str,
    rate_limiter: Optional[AdaptiveRateLimiter] = None,
) -> CountryResult:
    url = APPLE_API_URL_TEMPLATE.format(country=country_code.lower(), app_id=app_id)
    params = {
        "platform": "web",
        "include": APPLE_API_INCLUDE,
    }
    headers = _build_api_headers(country_code, app_id)

    backoff = INITIAL_BACKOFF
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            response = await client.get(url, params=params, headers=headers)
        except httpx.RequestError as exc:
            logger.warning(
                "Request error for app %s storefront %s (attempt %s/%s): %s",
                app_id,
                country_code.upper(),
                attempt,
                MAX_RETRIES,
                exc,
            )
            if attempt == MAX_RETRIES:
                return CountryResult(
                    country_code=country_code,
                    success=False,
                    offers=[],
                    error=str(exc),
                    error_type="retry_failed",
                )
            await asyncio.sleep(backoff + random.uniform(0.2, 0.8))
            backoff = min(backoff * 2, MAX_BACKOFF)
            continue

        status = response.status_code

        if status == httpx.codes.TOO_MANY_REQUESTS:
            # Notify rate limiter
            if rate_limiter:
                rate_limiter.on_429()
            
            # Use exponential backoff for 429 errors with longer wait times
            wait_time = min(backoff * 3, MAX_BACKOFF) + random.uniform(1, 3)
            logger.warning(
                "App %s storefront %s responded with 429 (attempt %s/%s); backing off for %.2f seconds",
                app_id,
                country_code.upper(),
                attempt,
                MAX_RETRIES,
                wait_time,
            )
            if attempt == MAX_RETRIES:
                return CountryResult(
                    country_code=country_code,
                    success=False,
                    offers=[],
                    status_code=status,
                    error="HTTP 429",
                    error_type="retry_failed",
                )
            await asyncio.sleep(wait_time)
            backoff = min(backoff * 2, MAX_BACKOFF)
            continue

        if 500 <= status < 600:
            logger.warning(
                "App %s storefront %s responded with %s (attempt %s/%s); backing off",
                app_id,
                country_code.upper(),
                status,
                attempt,
                MAX_RETRIES,
            )
            if attempt == MAX_RETRIES:
                return CountryResult(
                    country_code=country_code,
                    success=False,
                    offers=[],
                    status_code=status,
                    error=f"HTTP {status}",
                    error_type="retry_failed",
                )
            await asyncio.sleep(backoff + random.uniform(0.5, 1.5))
            backoff = min(backoff * 2, MAX_BACKOFF)
            continue

        if status == httpx.codes.NOT_FOUND:
            logger.info(
                "App %s not available in storefront %s (HTTP 404)",
                app_id,
                country_code.upper(),
            )
            return CountryResult(
                country_code=country_code,
                success=False,
                offers=[],
                status_code=status,
                error="App not available in this region",
                error_type="not_available",
            )
        
        if status != httpx.codes.OK:
            logger.warning(
                "App %s storefront %s responded with HTTP %s",
                app_id,
                country_code.upper(),
                status,
            )
            return CountryResult(
                country_code=country_code,
                success=False,
                offers=[],
                status_code=status,
                error=f"HTTP {status}",
                error_type="other",
            )

        try:
            payload = response.json()
        except ValueError as exc:  # pragma: no cover - defensive
            logger.debug(
                "Failed to decode Apple API payload for app %s storefront %s: %s",
                app_id,
                country_code.upper(),
                exc,
            )
            return CountryResult(
                country_code=country_code,
                success=False,
                offers=[],
                status_code=status,
                error="Invalid JSON payload",
                error_type="other",
            )

        data = payload.get("data") or []
        if not data:
            logger.info(
                "App %s storefront %s returned without data payload",
                app_id,
                country_code.upper(),
            )
            return CountryResult(
                country_code=country_code,
                success=False,
                offers=[],
                status_code=status,
                error="Empty API response",
                error_type="other",
            )

        relationships = data[0].get("relationships") or {}
        top_in_apps = relationships.get(APPLE_API_INCLUDE) or {}
        entries = top_in_apps.get("data") or []

        offers = parse_api_offers(entries, country_code, app_id)
        if not offers:
            logger.info(
                "App %s storefront %s returned without in-app purchase payload",
                app_id,
                country_code.upper(),
            )
            return CountryResult(
                country_code=country_code,
                success=False,
                offers=[],
                status_code=status,
                error="No in-app purchases found",
                error_type="other",
            )

        # Notify rate limiter of success
        if rate_limiter:
            rate_limiter.on_success()
        
        return CountryResult(
            country_code=country_code,
            success=True,
            offers=offers,
            status_code=status,
        )

    # Should not reach here, but fallback safeguard
    return CountryResult(
        country_code=country_code,
        success=False,
        offers=[],
        error="Exceeded retries",
        error_type="retry_failed",
    )


def classify_subscription_period(offer: OfferPrice) -> Tuple[str, str]:
    period = (offer.subscription_period or "").upper()
    if not offer.is_subscription:
        return "one_time", "One-time purchase"

    period_map = {
        "P1W": ("weekly", "Weekly"),
        "P1M": ("monthly", "Monthly"),
        "P3M": ("quarterly", "Quarterly"),
        "P6M": ("semiannual", "Semi-annual"),
        "P1Y": ("yearly", "Yearly"),
    }

    if period in period_map:
        return period_map[period]
    if period.startswith("P") and period.endswith("Y"):
        return "yearly", "Yearly"
    if period.startswith("P") and period.endswith("M"):
        return "monthly", "Monthly"
    if period.startswith("P") and period.endswith("W"):
        return "weekly", "Weekly"
    return "subscription", "Subscription"


def summarize_offer(entries: List[OfferPrice]) -> Dict[str, object]:
    sample = entries[0]
    period_key, period_label = classify_subscription_period(sample)

    rmb_values = [offer.rmb_price for offer in entries if offer.rmb_price is not None]
    local_values = [offer.price for offer in entries if offer.price is not None]

    def safe_median(values: List[float]) -> Optional[float]:
        try:
            return float(statistics.median(values))
        except statistics.StatisticsError:
            return None

    def safe_mean(values: List[float]) -> Optional[float]:
        try:
            return float(statistics.mean(values))
        except statistics.StatisticsError:
            return None

    median_rmb = safe_median(rmb_values)
    min_rmb = min(rmb_values) if rmb_values else None
    max_rmb = max(rmb_values) if rmb_values else None
    mean_rmb = safe_mean(rmb_values)

    primary_candidates = [offer.localized_name for offer in entries if offer.localized_name]
    if not primary_candidates:
        primary_candidates = [offer.offer_name for offer in entries if offer.offer_name]
    primary_name = None
    if primary_candidates:
        primary_name = Counter(primary_candidates).most_common(1)[0][0]

    alias_names = sorted({name for name in primary_candidates if name})

    price_stats = {
        "medianRmb": median_rmb,
        "meanRmb": mean_rmb,
        "minRmb": min_rmb,
        "maxRmb": max_rmb,
        "hasConversion": bool(rmb_values),
        "sampleLocalPrice": entries[0].price,
        "sampleCurrency": entries[0].currency_code.upper(),
        "medianLocal": safe_median(local_values),
    }

    price_key = price_stats["medianRmb"]
    if price_key is None:
        price_key = price_stats["medianLocal"]

    return {
        "canonicalId": sample.canonical_id,
        "offerName": sample.offer_name,
        "primaryName": primary_name or sample.offer_name or sample.localized_name,
        "aliases": alias_names,
        "isSubscription": sample.is_subscription,
        "subscriptionPeriod": sample.subscription_period,
        "subscriptionGroupId": sample.subscription_group_id,
        "subscriptionGroupName": sample.subscription_group_name,
        "priceFingerprint": {
            "periodKey": period_key,
            "periodLabel": period_label,
            "metricValue": price_key,
            **price_stats,
        },
        "countries": [
            {
                "countryCode": entry.country_code.upper(),
                "countryName": entry.country_name,
                "countryNameZh": entry.country_name_zh,
                "localizedName": entry.localized_name,
                "currencyCode": entry.currency_code.upper(),
                "price": entry.price,
                "priceString": entry.price_string,
                "priceFormatted": entry.price_formatted,
                "rmbPrice": round(entry.rmb_price, 2) if entry.rmb_price is not None else None,
                "rmbRate": entry.rmb_rate,
                "storeUrl": APPLE_APP_URL_TEMPLATE.format(
                    country=entry.country_code.lower(),
                    app_id=entry.app_id,
                ),
            }
            for entry in sorted(entries, key=lambda x: x.country_code)
        ],
    }


async def gather_offers(
    app_id: str,
    countries: Optional[Iterable[str]] = None,
    *,
    concurrency: int = DEFAULT_CONCURRENCY,
) -> tuple[Dict[str, List[OfferPrice]], List[CountryResult]]:
    countries_to_process = list(countries or get_all_country_codes())
    
    # Shuffle countries to distribute load across different regions
    random.shuffle(countries_to_process)

    connector_limits = httpx.Limits(max_keepalive_connections=concurrency, max_connections=concurrency * 2)
    rate_limiter = AdaptiveRateLimiter()
    
    async with httpx.AsyncClient(
        timeout=REQUEST_TIMEOUT,
        limits=connector_limits,
        headers={"User-Agent": get_random_user_agent()},
        follow_redirects=True,
    ) as client:
        semaphore = asyncio.Semaphore(concurrency)
        all_results: List[CountryResult] = []
        
        async def worker(code: str) -> CountryResult:
            async with semaphore:
                await rate_limiter.wait()
                return await fetch_country_page(client, app_id, code, rate_limiter)

        # Process in batches to avoid sustained rate limiting
        for batch_idx in range(0, len(countries_to_process), BATCH_SIZE):
            batch = countries_to_process[batch_idx:batch_idx + BATCH_SIZE]
            batch_num = (batch_idx // BATCH_SIZE) + 1
            total_batches = (len(countries_to_process) + BATCH_SIZE - 1) // BATCH_SIZE
            
            logger.info(
                "Processing batch %d/%d (%d countries, current rate: %.2fs/request)",
                batch_num,
                total_batches,
                len(batch),
                rate_limiter.interval,
            )
            
            tasks = [asyncio.create_task(worker(code)) for code in batch]
            batch_results = await asyncio.gather(*tasks)
            all_results.extend(batch_results)
            
            # Count 429 errors in this batch
            batch_429_count = sum(1 for r in batch_results if r.status_code == 429)
            if batch_429_count > 0:
                logger.warning("Batch had %d 429 errors", batch_429_count)
            
            # Delay between batches (except for last batch)
            if batch_idx + BATCH_SIZE < len(countries_to_process):
                await asyncio.sleep(BATCH_DELAY)

    offers_by_country: List[CountryResult] = []
    aggregated: Dict[str, List[OfferPrice]] = {}

    for result in all_results:
        offers_by_country.append(result)
        if not result.success:
            continue
        for offer in result.offers:
            aggregated.setdefault(offer.canonical_id, []).append(offer)

    return aggregated, offers_by_country


def apply_rmb_conversion(offers: Dict[str, List[OfferPrice]], rates: Dict[str, float]) -> None:
    """Mutate OfferPrice entries in-place with RMB conversions using provided rates."""
    for offer_list in offers.values():
        for entry in offer_list:
            if entry.currency_code.upper() == "CNY":
                entry.rmb_price = entry.price
                entry.rmb_rate = 1.0
                continue
            rate = rates.get(entry.currency_code.upper())
            if rate and rate > 0:
                entry.rmb_price = entry.price / rate
                entry.rmb_rate = rate
            else:
                entry.rmb_price = None
                entry.rmb_rate = None


async def get_app_name(app_id: str) -> Optional[str]:
    """Get app name by trying US first, then CN as fallback."""
    params = {"platform": "web"}
    async with httpx.AsyncClient(timeout=REQUEST_TIMEOUT, headers={"User-Agent": get_random_user_agent()}) as client:
        for country in ["us", "cn"]:
            try:
                response = await client.get(
                    APPLE_API_URL_TEMPLATE.format(country=country, app_id=app_id),
                    params=params,
                    headers=_build_api_headers(country, app_id),
                )
            except httpx.HTTPError:
                continue
            if response.status_code != httpx.codes.OK:
                continue
            try:
                payload = response.json()
            except ValueError:
                continue
            data = payload.get("data") or []
            if not data:
                continue
            attributes = data[0].get("attributes") or {}
            name = attributes.get("name")
            if isinstance(name, str) and name.strip():
                return name.strip()
    return None


async def scrape_app_store_prices(
    app_id: str,
    *,
    countries: Optional[Iterable[str]] = None,
    concurrency: int = DEFAULT_CONCURRENCY,
    use_cache: bool = True,
) -> Dict[str, object]:
    # Check cache first
    cache_key = f"{app_id}:{sorted(countries) if countries else 'all'}"
    if use_cache and cache_key in _result_cache:
        cached_time, cached_result = _result_cache[cache_key]
        age = time.time() - cached_time
        if age < CACHE_TTL:
            logger.info("Using cached result for app %s (age: %.1fs)", app_id, age)
            return cached_result
        else:
            # Clean up expired cache
            del _result_cache[cache_key]
    
    # Get app name first
    app_name = await get_app_name(app_id)
    
    offers_by_canonical_id, per_country_results = await gather_offers(
        app_id,
        countries=countries,
        concurrency=concurrency,
    )

    currencies = {
        offer.currency_code.upper()
        for offer_list in offers_by_canonical_id.values()
        for offer in offer_list
    }

    rates: Dict[str, float] = {}
    if currencies:
        try:
            rates = await fetch_exchange_rates("CNY")
        except Exception as exc:  # pragma: no cover - defensive
            logger.warning("Failed to load exchange rates: %s", exc)
            rates = {}

    if rates:
        apply_rmb_conversion(offers_by_canonical_id, rates)

    error_reports = [
        {
            "countryCode": result.country_code.upper(),
            "countryName": get_country_names(result.country_code),
            "countryNameZh": get_country_names_zh(result.country_code),
            "error": result.error,
            "statusCode": result.status_code,
            "errorType": result.error_type,
        }
        for result in per_country_results
        if not result.success
    ]

    def normalize_label(value: Optional[str]) -> str:
        if not value:
            return ""
        return " ".join(value.split()).strip().lower()

    plan_period_entries: Dict[tuple[str, str], List[OfferPrice]] = defaultdict(list)
    plan_period_meta: Dict[tuple[str, str], Dict[str, object]] = {}

    for entries in offers_by_canonical_id.values():
        summary = summarize_offer(entries)
        display_label = summary["primaryName"] or summary["offerName"] or summary["canonicalId"]
        plan_key = normalize_label(display_label) or summary["canonicalId"]
        period_key = summary["priceFingerprint"].get("periodKey") or "other"
        bucket_key = (plan_key, period_key)

        plan_period_entries[bucket_key].extend(entries)
        meta = plan_period_meta.setdefault(
            bucket_key,
            {
                "label": display_label,
                "aliases": set(),
            },
        )
        meta["aliases"].add(display_label)
        meta["aliases"].update(summary["aliases"] or [])

    offers_payload: List[Dict[str, object]] = []

    for (plan_key, period_key), period_entries in plan_period_entries.items():
        summary = summarize_offer(period_entries)
        metric = summary["priceFingerprint"].get("metricValue")
        summary["priceFingerprint"]["rank"] = 1
        meta = plan_period_meta[(plan_key, period_key)]
        offers_payload.append(
            {
                "key": f"{plan_key}-{period_key}",
                "label": meta["label"],
                "aliases": sorted(meta["aliases"]),
                "periods": [summary],
                "sortMetric": metric if metric is not None else float("inf"),
            }
        )

    offers_payload.sort(key=lambda group: (group.get("sortMetric") or float("inf"), group.get("label", "")))

    fetched_success = [r for r in per_country_results if r.success]
    failed_results = [r for r in per_country_results if not r.success]
    not_available_results = [r for r in failed_results if r.error_type == "not_available"]
    retry_failed_results = [r for r in failed_results if r.error_type == "retry_failed"]

    logger.info(
        "Completed scrape for app %s - successful storefronts: %s, not available: %s, retry failed: %s",
        app_id,
        len(fetched_success),
        len(not_available_results),
        len(retry_failed_results),
    )
    if failed_results:
        preview = "; ".join(
            f"{item.country_code.upper()}: {item.error or 'unknown'}" for item in failed_results[:10]
        )
        logger.info("Failure sample: %s", preview)
    
    result = {
        "appId": app_id,
        "appName": app_name,
        "groups": offers_payload,
        "summary": {
            "countriesRequested": len(per_country_results),
            "countriesWithPrices": len(fetched_success),
            "countriesNotAvailable": len(not_available_results),
            "countriesRetryFailed": len(retry_failed_results),
            "countriesFailed": len(failed_results),
        },
        "errors": error_reports,
    }
    
    # Cache the result
    if use_cache:
        _result_cache[cache_key] = (time.time(), result)
        # Clean old cache entries (keep only last 50)
        if len(_result_cache) > 50:
            oldest_keys = sorted(_result_cache.keys(), key=lambda k: _result_cache[k][0])[:10]
            for old_key in oldest_keys:
                del _result_cache[old_key]
    
    return result
