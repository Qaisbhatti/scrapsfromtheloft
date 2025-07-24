"""
Async Transcript Scraper

Fetches HTML from URLs, extracts metadata to JSON and transcript to TXT.
- Updates output files on each iteration
- Stores full traceback on errors
- Resumes from where it left off on restart
"""

import asyncio
import aiohttp
import aiofiles
import json
import os
import re
import traceback
from datetime import datetime
from bs4 import BeautifulSoup
from urllib.parse import urlparse
from typing import Optional
from dataclasses import dataclass, asdict


# File paths for tracking progress and errors
PROGRESS_FILE = "scraper_progress.json"
ERROR_LOG_FILE = "scraper_errors.log"
OUTPUT_JSON_FILE = "all_transcripts_metadata.json"
OUTPUT_TXT_FILE = "all_transcripts.txt"


@dataclass
class ScrapedData:
    """Container for scraped data."""
    url: str
    metadata: dict
    transcript_title: str
    transcript_lines: list


def sanitize_filename(url: str) -> str:
    """Generate a safe filename from URL."""
    parsed = urlparse(url)
    path = parsed.path.strip('/')
    filename = path.split('/')[-1] if '/' in path else path
    filename = re.sub(r'-transcript/?$', '', filename)
    filename = re.sub(r'[<>:"/\\|?*]', '-', filename)
    return filename or 'output'


def extract_metadata(soup: BeautifulSoup, url: str) -> dict:
    """
    Extract metadata from HTML (everything before | Transcript).
    Includes image link, YouTube video link, and long description.

    Long description extraction:
    1. If "***" exists, take all paragraphs before it
    2. If no "***", take paragraphs before "| Transcript" or first "[" bracket
    """
    metadata = {
        "url": url,
        "title": "",
        "short_description": "",
        "long_description": "",
        "image_link": "",
        "video_link": "",
        "release_date": "",
        "location": ""
    }

    # Extract title
    title_tag = soup.find('title')
    if title_tag:
        metadata["title"] = title_tag.get_text(strip=True)

    # Extract meta description
    meta_desc = soup.find('meta', attrs={'name': 'description'})
    if meta_desc and meta_desc.get('content'):
        metadata["short_description"] = meta_desc['content']

    # Extract OG image
    og_image = soup.find('meta', attrs={'property': 'og:image'})
    if og_image and og_image.get('content'):
        metadata["image_link"] = og_image['content']

    # Extract published time
    pub_time = soup.find('meta', attrs={'property': 'article:published_time'})
    if pub_time and pub_time.get('content'):
        metadata["release_date"] = pub_time['content']

    # Extract YouTube video link from iframe
    iframe = soup.find('iframe', src=re.compile(r'youtube|youtu\.be', re.IGNORECASE))
    if iframe and iframe.get('src'):
        video_src = iframe['src']
        if 'embed/' in video_src:
            video_id = video_src.split('embed/')[-1].split('?')[0]
            metadata["video_link"] = f"https://youtu.be/{video_id}"
        else:
            metadata["video_link"] = video_src
    else:
        youtube_link = soup.find('a', href=re.compile(r'youtube\.com/watch|youtu\.be', re.IGNORECASE))
        if youtube_link:
            metadata["video_link"] = youtube_link['href']

    # Extract long description (content before *** or before transcript)
    metadata["long_description"] = extract_long_description(soup)

    return metadata


def extract_long_description(soup: BeautifulSoup) -> str:
    """
    Extract long description from HTML content.

    Strategy:
    1. If "***" separator exists, take all paragraphs before it
    2. If no "***", take paragraphs before "| Transcript" or first "[" bracket
    3. Skip paragraphs that look like titles (contain "| Transcript")
    """
    paragraphs = soup.find_all('p')
    long_desc_parts = []
    stop_markers = ['***', '* * *', '|Transcript', '| Transcript']

    # Find the stopping point
    stop_index = len(paragraphs)

    for i, p in enumerate(paragraphs):
        text = p.get_text(strip=True)

        # Check for *** separator
        if text in ['***', '* * *']:
            stop_index = i
            break

        # Check for "| Transcript" marker
        if '| Transcript' in text:
            stop_index = i
            break

        # Check for first "[" bracket (transcript start without marker)
        if text.startswith('['):
            stop_index = i
            break

    # Collect paragraphs before the stop point
    for p in paragraphs[:stop_index]:
        text = p.get_text(strip=True)

        # Skip empty paragraphs
        if not text:
            continue

        # Skip very short text (likely navigation/buttons)
        if len(text) < 20:
            continue

        # Skip if it contains "| Transcript" (it's a title, not description)
        if '| Transcript' in text:
            continue

        # Skip if it looks like metadata (dates, tags, etc.)
        if any(skip in text.lower() for skip in ['share this', 'read more', 'posted on', 'tagged']):
            continue

        long_desc_parts.append(text)

    # Join paragraphs with newlines
    return '\n\n'.join(long_desc_parts)


def extract_transcript(soup: BeautifulSoup) -> tuple[str, list]:
    """
    Extract transcript content from HTML.

    Strategy:
    1. First, look for "| Transcript" marker
    2. If not found, look for first paragraph starting with "[" (stage direction)

    Returns tuple of (title, transcript_lines).
    """
    title = ""
    transcript_lines = []
    found_transcript = False
    transcript_start_index = -1

    paragraphs = soup.find_all('p')

    # First pass: look for "| Transcript" marker
    for i, p in enumerate(paragraphs):
        text = p.get_text(strip=True)
        if '| Transcript' in text:
            found_transcript = True
            title = text
            transcript_start_index = i + 1
            break

    # Second pass: if no "| Transcript", look for first "[" bracket
    if not found_transcript:
        for i, p in enumerate(paragraphs):
            text = p.get_text(strip=True)
            if text and text.startswith('['):
                found_transcript = True
                transcript_start_index = i
                # Try to get title from page title or previous strong/heading
                title_tag = soup.find('title')
                if title_tag:
                    title = title_tag.get_text(strip=True)
                break

    # Extract transcript lines starting from found index
    if found_transcript and transcript_start_index >= 0:
        for p in paragraphs[transcript_start_index:]:
            text = p.get_text(strip=True)

            if not text:
                continue

            # Stop at footer markers
            if any(marker in text for marker in ['SHARE THIS ARTICLE', 'Leave a Comment', 'Read More', 'More:']):
                break

            transcript_lines.append(text)

    return title, transcript_lines


class ProgressTracker:
    """Track progress and enable resume functionality."""

    def __init__(self, progress_file: str, output_dir: str):
        self.progress_file = os.path.join(output_dir, progress_file)
        self.output_dir = output_dir
        self.processed_urls = set()
        self.failed_urls = set()
        self.total_urls = 0
        self.load_progress()

    def load_progress(self) -> None:
        """Load progress from file if exists."""
        if os.path.exists(self.progress_file):
            try:
                with open(self.progress_file, 'r', encoding='utf-8') as f:
                    data = json.load(f)
                    self.processed_urls = set(data.get('processed_urls', []))
                    self.failed_urls = set(data.get('failed_urls', []))
                    print(f"Resumed: {len(self.processed_urls)} URLs already processed, {len(self.failed_urls)} failed")
            except (json.JSONDecodeError, IOError):
                self.processed_urls = set()
                self.failed_urls = set()

    def save_progress(self) -> None:
        """Save current progress to file."""
        data = {
            'processed_urls': list(self.processed_urls),
            'failed_urls': list(self.failed_urls),
            'last_updated': datetime.now().isoformat(),
            'total_processed': len(self.processed_urls),
            'total_failed': len(self.failed_urls)
        }
        with open(self.progress_file, 'w', encoding='utf-8') as f:
            json.dump(data, f, indent=2)

    def mark_processed(self, url: str) -> None:
        """Mark URL as successfully processed."""
        self.processed_urls.add(url)
        self.failed_urls.discard(url)

    def mark_failed(self, url: str) -> None:
        """Mark URL as failed."""
        self.failed_urls.add(url)

    def is_processed(self, url: str) -> bool:
        """Check if URL was already processed."""
        return url in self.processed_urls

    def get_remaining_urls(self, all_urls: list) -> list:
        """Get URLs that haven't been processed yet."""
        return [url for url in all_urls if url not in self.processed_urls]


class ErrorLogger:
    """Log errors with full traceback."""

    def __init__(self, error_file: str, output_dir: str):
        self.error_file = os.path.join(output_dir, error_file)

    async def log_error(self, url: str, error: Exception) -> None:
        """Log error with full traceback."""
        timestamp = datetime.now().isoformat()
        tb = traceback.format_exc()

        error_entry = f"""
{'='*80}
TIMESTAMP: {timestamp}
URL: {url}
ERROR: {type(error).__name__}: {str(error)}
TRACEBACK:
{tb}
{'='*80}
"""
        async with aiofiles.open(self.error_file, 'a', encoding='utf-8') as f:
            await f.write(error_entry)


class OutputManager:
    """Manage output JSON and TXT files with incremental updates."""

    def __init__(self, output_dir: str, json_file: str, txt_file: str):
        self.output_dir = output_dir
        self.json_path = os.path.join(output_dir, json_file)
        self.txt_path = os.path.join(output_dir, txt_file)
        self.all_metadata = []
        self.lock = asyncio.Lock()
        self._load_existing()

    def _load_existing(self) -> None:
        """Load existing data from output files."""
        if os.path.exists(self.json_path):
            try:
                with open(self.json_path, 'r', encoding='utf-8') as f:
                    self.all_metadata = json.load(f)
                print(f"Loaded {len(self.all_metadata)} existing metadata entries")
            except (json.JSONDecodeError, IOError):
                self.all_metadata = []

    async def add_entry(self, data: ScrapedData) -> None:
        """Add new entry and update output files."""
        async with self.lock:
            # Check if URL already exists (update if so)
            existing_idx = None
            for i, entry in enumerate(self.all_metadata):
                if entry.get('url') == data.url:
                    existing_idx = i
                    break

            if existing_idx is not None:
                self.all_metadata[existing_idx] = data.metadata
            else:
                self.all_metadata.append(data.metadata)

            # Save updated JSON file
            await self._save_json()

            # Append to TXT file
            await self._append_txt(data)

    async def _save_json(self) -> None:
        """Save all metadata to JSON file."""
        async with aiofiles.open(self.json_path, 'w', encoding='utf-8') as f:
            await f.write(json.dumps(self.all_metadata, indent=2, ensure_ascii=False))

    async def _append_txt(self, data: ScrapedData) -> None:
        """Append transcript to TXT file."""
        if not data.transcript_lines:
            return

        # Create separator and content
        separator = f"\n\n{'='*80}\n\n"
        content = ""

        if data.transcript_title:
            content += f"**{data.transcript_title}**\n\n"

        content += '\n\n'.join(data.transcript_lines)

        # Check if file exists to determine if we need separator
        file_exists = os.path.exists(self.txt_path) and os.path.getsize(self.txt_path) > 0

        async with aiofiles.open(self.txt_path, 'a', encoding='utf-8') as f:
            if file_exists:
                await f.write(separator)
            await f.write(content)


async def fetch_and_process(
    session: aiohttp.ClientSession,
    url: str,
    semaphore: asyncio.Semaphore,
    progress: ProgressTracker,
    error_logger: ErrorLogger,
    output_manager: OutputManager
) -> Optional[ScrapedData]:
    """Fetch URL and extract metadata + transcript."""
    headers = {
        'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
        'Accept-Language': 'en-US,en;q=0.9',
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/143.0.0.0 Safari/537.36',
    }

    async with semaphore:
        try:
            async with session.get(url, headers=headers, timeout=aiohttp.ClientTimeout(total=30)) as response:
                if response.status != 200:
                    raise Exception(f"HTTP {response.status}")

                html = await response.text()

            # Parse HTML
            soup = BeautifulSoup(html, 'html.parser')

            # Extract data
            metadata = extract_metadata(soup, url)
            title, transcript_lines = extract_transcript(soup)

            data = ScrapedData(
                url=url,
                metadata=metadata,
                transcript_title=title,
                transcript_lines=transcript_lines
            )

            # Update output files
            await output_manager.add_entry(data)

            # Mark as processed and save progress
            progress.mark_processed(url)
            progress.save_progress()

            print(f"  OK: {sanitize_filename(url)}")
            return data

        except Exception as e:
            # Log error with full traceback
            await error_logger.log_error(url, e)
            progress.mark_failed(url)
            progress.save_progress()
            print(f"  FAILED: {sanitize_filename(url)} - {e}")
            return None


async def process_urls(
    urls: list,
    output_dir: str = "output",
    max_concurrent: int = 5
) -> tuple[list[ScrapedData], str, str]:
    """
    Process multiple URLs concurrently.

    Args:
        urls: List of URLs to process
        output_dir: Directory to save output files
        max_concurrent: Maximum concurrent requests

    Returns:
        Tuple of (results list, json_path, txt_path)
    """
    # Create output directory
    os.makedirs(output_dir, exist_ok=True)

    # Initialize managers
    progress = ProgressTracker(PROGRESS_FILE, output_dir)
    error_logger = ErrorLogger(ERROR_LOG_FILE, output_dir)
    output_manager = OutputManager(output_dir, OUTPUT_JSON_FILE, OUTPUT_TXT_FILE)

    # Get remaining URLs (skip already processed)
    remaining_urls = progress.get_remaining_urls(urls)

    if not remaining_urls:
        print("All URLs have been processed!")
        return [], output_manager.json_path, output_manager.txt_path

    print(f"Total URLs: {len(urls)}")
    print(f"Already processed: {len(urls) - len(remaining_urls)}")
    print(f"Remaining: {len(remaining_urls)}")
    print(f"Max concurrent: {max_concurrent}\n")

    # Semaphore to limit concurrent requests
    semaphore = asyncio.Semaphore(max_concurrent)

    # Create aiohttp session
    connector = aiohttp.TCPConnector(limit=max_concurrent)

    results = []

    try:
        async with aiohttp.ClientSession(connector=connector) as session:
            for i, url in enumerate(remaining_urls, 1):
                print(f"[{i}/{len(remaining_urls)}]", end="")
                result = await fetch_and_process(
                    session, url, semaphore,
                    progress, error_logger, output_manager
                )
                if result:
                    results.append(result)

    except KeyboardInterrupt:
        print("\n\nInterrupted! Progress has been saved.")
        print(f"Run the script again to resume from URL #{len(progress.processed_urls) + 1}")
        progress.save_progress()

    except Exception as e:
        # Log any unexpected errors
        tb = traceback.format_exc()
        timestamp = datetime.now().isoformat()

        error_entry = f"""
{'='*80}
TIMESTAMP: {timestamp}
FATAL ERROR: {type(e).__name__}: {str(e)}
TRACEBACK:
{tb}
{'='*80}
"""
        with open(os.path.join(output_dir, ERROR_LOG_FILE), 'a', encoding='utf-8') as f:
            f.write(error_entry)

        print(f"\nFatal error occurred: {e}")
        print(f"Full traceback saved to: {os.path.join(output_dir, ERROR_LOG_FILE)}")
        progress.save_progress()

    # Final summary
    print(f"\n{'='*50}")
    print(f"SUMMARY")
    print(f"{'='*50}")
    print(f"Processed this session: {len(results)}")
    print(f"Total processed: {len(progress.processed_urls)}")
    print(f"Total failed: {len(progress.failed_urls)}")
    print(f"\nOutput files:")
    print(f"  JSON: {output_manager.json_path}")
    print(f"  TXT:  {output_manager.txt_path}")
    print(f"  Progress: {progress.progress_file}")
    print(f"  Errors: {os.path.join(output_dir, ERROR_LOG_FILE)}")

    return results, output_manager.json_path, output_manager.txt_path


async def main():
    """Main entry point."""
    import sys

    urls_file = "all_products_urls.json"
    output_dir = "output"
    max_concurrent = 5

    # Parse command line arguments
    if len(sys.argv) > 1:
        urls_file = sys.argv[1]
    if len(sys.argv) > 2:
        output_dir = sys.argv[2]
    if len(sys.argv) > 3:
        max_concurrent = int(sys.argv[3])

    # Load URLs
    try:
        with open(urls_file, 'r', encoding='utf-8') as f:
            urls = json.load(f)
    except FileNotFoundError:
        print(f"Error: File '{urls_file}' not found")
        sys.exit(1)
    except json.JSONDecodeError:
        print(f"Error: Invalid JSON in '{urls_file}'")
        sys.exit(1)

    # Remove duplicates while preserving order
    unique_urls = list(dict.fromkeys(urls))
    if len(unique_urls) < len(urls):
        print(f"Removed {len(urls) - len(unique_urls)} duplicate URLs\n")

    # Process URLs
    results, json_path, txt_path = await process_urls(unique_urls, output_dir, max_concurrent)

    return results, json_path, txt_path


if __name__ == "__main__":
    results, json_path, txt_path = asyncio.run(main())
