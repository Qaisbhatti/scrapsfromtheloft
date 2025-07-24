# ScrapsFromTheLoft

Stand-up transcripts archive.

## What this is

Python scraper that collects structured data from **ScrapsFromTheLoft**. Pages are fetched, parsed, and written to a JSON/CSV dataset.

## Script

- `async_scraper.py` — entry point.

Run:

```bash
python async_scraper.py
```

You may need to `pip install` the libraries the script imports (requests / httpx / playwright / selenium / pandas / beautifulsoup4 — see the top of the script).

## Data

- `scrapsfromtheloft_data.csv` — scraped output (~1.0 MB).

## Status

Personal scraping project. Code is provided as-is.

## Notes

- This project was written for educational purposes.
- Respect the target site's `robots.txt` and terms of service before re-running.
