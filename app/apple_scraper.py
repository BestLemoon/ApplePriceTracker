from __future__ import annotations

import asyncio
import json
import logging
import random
import statistics
from collections import Counter, defaultdict
from dataclasses import dataclass
from typing import Dict, Iterable, List, Optional, Tuple
from urllib.parse import parse_qs

import httpx
from bs4 import BeautifulSoup
import time

from .config import get_all_country_codes, get_country_names, get_country_names_zh

logger = logging.getLogger(__name__)

APPLE_APP_URL_TEMPLATE = "https://apps.apple.com/{country}/app/id{app_id}"
USER_AGENT = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/129.0.0.0 Safari/537.36"
)
DEFAULT_CONCURRENCY = 4
REQUEST_TIMEOUT = httpx.Timeout(30.0, connect=10.0)
MAX_RETRIES = 5
INITIAL_BACKOFF = 1.0
MAX_BACKOFF = 12.0
REQUEST_THROTTLE_INTERVAL = 0.35
REQUEST_THROTTLE_JITTER = 0.35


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


async def fetch_exchange_rates(base_currency: str = "CNY") -> Dict[str, float]:
    """Fetch conversion rates relative to the base currency."""
    url = f"https://open.er-api.com/v6/latest/{base_currency}"
    async with httpx.AsyncClient(timeout=REQUEST_TIMEOUT, headers={"User-Agent": USER_AGENT}) as client:
        response = await client.get(url)
        response.raise_for_status()
        payload = response.json()
    if payload.get("result") != "success":
        raise RuntimeError(f"Exchange rate API error: {payload}")
    rates: Dict[str, float] = payload.get("rates", {})
    return rates


async def fetch_country_page(client: httpx.AsyncClient, app_id: str, country_code: str) -> CountryResult:
    url = APPLE_APP_URL_TEMPLATE.format(country=country_code, app_id=app_id)
    headers = {
        "User-Agent": USER_AGENT,
        "Accept-Language": f"en-{country_code.upper()},en;q=0.8",
    }

    backoff = INITIAL_BACKOFF
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            response = await client.get(url, headers=headers)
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
            logger.warning(
                "App %s storefront %s responded with 429 (attempt %s/%s); backing off",
                app_id,
                country_code.upper(),
                attempt,
                MAX_RETRIES,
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
            await asyncio.sleep(5.0)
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

        offers = parse_in_app_offers(response.text, country_code, app_id)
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


def parse_in_app_offers(html: str, country_code: str, app_id: str) -> List[OfferPrice]:
    soup = BeautifulSoup(html, "html.parser")
    script = soup.find("script", id="shoebox-media-api-cache-apps")
    if not script or not script.string:
        return []

    try:
        outer = json.loads(script.string)
        if not outer:
            return []
        first_key = next(iter(outer))
        payload = json.loads(outer[first_key])
    except (json.JSONDecodeError, StopIteration) as exc:
        logger.debug("Failed to decode Apple payload for %s: %s", country_code, exc)
        return []

    offers: List[OfferPrice] = []
    for node in payload.get("d", []):
        relationships = node.get("relationships", {})
        top_in_apps = relationships.get("top-in-apps", {})
        for entry in top_in_apps.get("data", []):
            attributes = entry.get("attributes", {})
            offer_list = attributes.get("offers") or []
            for offer in offer_list:
                buy_params = offer.get("buyParams", "")
                params = parse_qs(buy_params)
                canonical_id = params.get("salableAdamId", [None])[0]
                offer_name = params.get("offerName", [offer.get("offerName")])[0]
                price = offer.get("price")
                currency_code = offer.get("currencyCode")
                price_string = offer.get("priceString")
                price_formatted = offer.get("priceFormatted")
                localized_name = attributes.get("name")
                description = attributes.get("description")
                subscription_period = offer.get("recurringSubscriptionPeriod")
                is_subscription = bool(attributes.get("isSubscription"))
                group_id = attributes.get("subscriptionFamilyId")
                group_name = attributes.get("subscriptionFamilyName")

                if price is None or currency_code is None:
                    continue

                offers.append(
                    OfferPrice(
                        country_code=country_code,
                        country_name=get_country_names(country_code),
                        country_name_zh=get_country_names_zh(country_code),
                        localized_name=localized_name,
                        description=description,
                        currency_code=currency_code,
                        price=float(price),
                        price_string=price_string,
                        price_formatted=price_formatted,
                        buy_params=buy_params,
                        is_subscription=is_subscription,
                        subscription_period=subscription_period,
                        offer_name=offer_name,
                        canonical_id=canonical_id or (offer_name or localized_name or "unknown"),
                        subscription_group_id=group_id,
                        subscription_group_name=group_name,
                        app_id=app_id,
                    )
                )
    return offers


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

    connector_limits = httpx.Limits(max_keepalive_connections=concurrency, max_connections=concurrency * 2)
    async with httpx.AsyncClient(
        timeout=REQUEST_TIMEOUT,
        limits=connector_limits,
        headers={"User-Agent": USER_AGENT},
        follow_redirects=True,
    ) as client:
        semaphore = asyncio.Semaphore(concurrency)
        throttle_lock = asyncio.Lock()
        last_request_time = 0.0
        tasks = []

        async def throttle_request() -> None:
            nonlocal last_request_time
            async with throttle_lock:
                now = time.monotonic()
                wait = REQUEST_THROTTLE_INTERVAL - (now - last_request_time)
                if wait > 0:
                    await asyncio.sleep(wait)
                await asyncio.sleep(random.uniform(0, REQUEST_THROTTLE_JITTER))
                last_request_time = time.monotonic()

        async def worker(code: str) -> CountryResult:
            async with semaphore:
                await throttle_request()
                return await fetch_country_page(client, app_id, code)

        for code in countries_to_process:
            tasks.append(asyncio.create_task(worker(code)))

        results = await asyncio.gather(*tasks)

    offers_by_country: List[CountryResult] = []
    aggregated: Dict[str, List[OfferPrice]] = {}

    for result in results:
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
    for country in ["us", "cn"]:
        try:
            url = APPLE_APP_URL_TEMPLATE.format(country=country, app_id=app_id)
            async with httpx.AsyncClient(timeout=REQUEST_TIMEOUT, headers={"User-Agent": USER_AGENT}) as client:
                response = await client.get(url)
                if response.status_code == 200:
                    soup = BeautifulSoup(response.text, "html.parser")
                    # Try to find app name in various places
                    title_tag = soup.find("h1", {"data-test-id": "product-title"})
                    if title_tag:
                        return title_tag.get_text().strip()
                    
                    # Fallback to meta title
                    meta_title = soup.find("meta", property="og:title")
                    if meta_title:
                        return meta_title.get("content", "").strip()
        except Exception:
            continue
    return None


async def scrape_app_store_prices(
    app_id: str,
    *,
    countries: Optional[Iterable[str]] = None,
    concurrency: int = DEFAULT_CONCURRENCY,
) -> Dict[str, object]:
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
    return {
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
