# Apple In-App Price Tracker

Fetches in-app purchase pricing for an App Store app across every available storefront, aligns products by Apple's canonical identifiers, and converts prices to RMB. A lightweight FastAPI backend performs the crawl, while a single-page front-end visualises the aligned results.

## Getting Started

1. Install dependencies:

   ```bash
   python -m venv .venv
   source .venv/bin/activate
   pip install -r requirements.txt
   ```

2. Launch the web app:

   ```bash
   uvicorn app.main:app --reload
   ```

3. Visit [http://127.0.0.1:8000](http://127.0.0.1:8000) and paste either the App Store URL or the numeric ID. The crawler automatically scans every storefront (this can take several minutes).

## How It Works

- **Scraper** - For each storefront ISO code we fetch the public product page, extract the Fastboot payload (`shoebox-media-api-cache-apps`), and read the `top-in-apps` relationship for IAP metadata. Canonical alignment relies on the `salableAdamId` and `offerName` values embedded inside `buyParams`.
- **Currency conversion** - Unique currency codes are converted into RMB using the [open.er-api.com](https://www.exchangerate-api.com) rates (base `CNY`).
- **Price fingerprint** - 以 Apple 的订阅 ID 对齐计划，再按周期生成人民币指纹；在前端按“计划名称 + 周期”渲染标签，便于快速切换查看。
- **Results** - The API returns a summary, per-offer breakdown grouped by subscription tier, and an error list for storefronts where the app is unavailable.

## API Reference

`GET /api/prices`

Query parameters:

- `appId` (required): Numeric App Store identifier (`id` portion of the URL).
- `countries`: Optional comma-separated ISO 3166-1 alpha-2 storefront codes.
- `limit`: Optional integer to cap the storefront crawl count (useful for tests).
- `concurrency`: Optional integer (default 4) to tweak parallel request fan-out.

Response payload highlights:

- `summary`: Crawl totals.
- `groups`: 计划分组。每个分组代表某个具体的 App 内购计划（会在标签里同时注明周期），内部包含多个周期实体及其国家价格列表。

Example:

```bash
curl 'http://127.0.0.1:8000/api/prices?appId=6448311069&countries=us,tr,gb'
```

## Notes

- Apple throttles aggressively; large crawls may take 1-2 minutes. Reduce `concurrency` if you see many failures.
- Some storefront ISO codes from the ISO dataset do not correspond to an App Store region. These simply surface in the error list.
- All prices originate from the public App Store pages, so availability depends on what Apple exposes in the `top-in-apps` relationship.
