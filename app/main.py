from __future__ import annotations

import logging
from pathlib import Path
from typing import List, Optional

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from .apple_scraper import DEFAULT_CONCURRENCY, scrape_app_store_prices
from .config import BASE_DIR, get_all_country_codes

logging.basicConfig(
    level=logging.WARNING,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger(__name__)

app = FastAPI(
    title="Apple In-App Price Tracker",
    version="0.1.0",
    description="Scrape Apple App Store in-app purchase prices across countries.",
)

static_dir = BASE_DIR / "static"
if static_dir.exists():
    app.mount("/static", StaticFiles(directory=static_dir), name="static")


@app.get("/", response_class=FileResponse)
async def index() -> FileResponse:
    index_path = static_dir / "index.html"
    if not index_path.exists():
        raise HTTPException(status_code=404, detail="Missing frontend assets")
    return FileResponse(index_path)


# Removed explicit favicon route; static files served under /static


@app.get("/api/prices")
async def get_prices(
    appId: str = Query(..., min_length=5, description="Numeric App Store identifier."),
    countries: Optional[str] = Query(None, description="Comma separated ISO codes to limit crawler."),
    limit: Optional[int] = Query(None, ge=1, le=250, description="Limit number of countries for testing."),
    concurrency: int = Query(DEFAULT_CONCURRENCY, ge=1, le=40, description="Concurrent request cap."),
):
    country_list: Optional[List[str]] = None

    if countries:
        parsed = [item.strip().lower() for item in countries.split(",") if item.strip()]
        if not parsed:
            raise HTTPException(status_code=400, detail="No valid country codes supplied")
        country_list = parsed
    elif limit:
        country_list = list(get_all_country_codes()[:limit])

    data = await scrape_app_store_prices(
        app_id=appId,
        countries=country_list,
        concurrency=concurrency,
    )

    if not data.get("groups"):
        raise HTTPException(status_code=404, detail="No in-app purchases detected for supplied app")

    return data


@app.get("/healthz")
async def health_check() -> dict[str, str]:
    return {"status": "ok"}
