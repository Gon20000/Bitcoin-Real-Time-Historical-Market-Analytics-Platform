"""Shared Binance Vision historical klines download and extraction helpers."""

from __future__ import annotations

import csv
import hashlib
import importlib
import json
import logging
import os
import re
import sys
import time
import zipfile
from collections.abc import Callable
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode, urlparse
from urllib.request import Request, urlopen

import pendulum

_SCRIPTS_DIR = str(Path(__file__).resolve().parent)
if _SCRIPTS_DIR not in sys.path:
    sys.path.insert(0, _SCRIPTS_DIR)

adls_storage = importlib.import_module("adls_storage")

logger = logging.getLogger(__name__)

DEFAULT_DATA_DIR = Path(
    os.getenv("HISTORICAL_DATA_DIR", "/opt/spark/data/bronze/historical")
)

SYMBOL = "BTCUSDT"
INTERVAL = "1s"
DEFAULT_HISTORICAL_START_DATE = "2017-08-17"

MONTHLY_URL = (
    f"https://data.binance.vision/data/spot/monthly/klines/{SYMBOL}/{INTERVAL}/"
)
DAILY_URL = f"https://data.binance.vision/data/spot/daily/klines/{SYMBOL}/{INTERVAL}/"
BINANCE_API_KLINES_URL = "https://api.binance.com/api/v3/klines"

CHUNK_SIZE = 1024 * 1024
LOG_INTERVAL = 100 * 1024 * 1024
MAX_EXTRACTED_BYTES = 20 * 1024**3  # 20 GB
MONTH_BOUNDARY_GRACE_DAYS = 10
KLINES_API_LIMIT = 1000

CHECKSUM_PATTERN = re.compile(r"^[0-9a-fA-F]{64}$")
MONTHLY_CSV_PATTERN = re.compile(
    rf"^{re.escape(SYMBOL)}-{re.escape(INTERVAL)}-(\d{{4}}-\d{{2}})\.csv$"
)
ARCHIVE_PARTITION_PATTERN = re.compile(
    rf"^{re.escape(SYMBOL)}-{re.escape(INTERVAL)}-(\d{{4}}-\d{{2}})(?:-\d{{2}}(?:-intraday)?)?\.csv$"
)


def set_group_writable_umask() -> None:
    """Use group-writable umask (0002) on POSIX hosts so shared mounts stay collaborative."""
    if hasattr(os, "umask"):
        os.umask(0o002)


def validate_binance_url(url: str) -> None:
    """Ensure archive and checksum URLs target Binance Vision over HTTPS."""
    parsed_url = urlparse(url)

    if (
        parsed_url.scheme != "https"
        or parsed_url.hostname != "data.binance.vision"
        or parsed_url.port not in (None, 443)
        or parsed_url.username is not None
        or parsed_url.password is not None
    ):
        raise ValueError(f"Invalid Binance URL: {url}")


def validate_binance_api_url(url: str) -> None:
    """Ensure REST kline URLs target the official Binance API over HTTPS."""
    parsed_url = urlparse(url)

    if (
        parsed_url.scheme != "https"
        or parsed_url.hostname != "api.binance.com"
        or parsed_url.port not in (None, 443)
        or parsed_url.username is not None
        or parsed_url.password is not None
    ):
        raise ValueError(f"Invalid Binance API URL: {url}")


def resolve_run_range(
    context: dict[str, Any],
    *,
    now_fn: Callable[[str], pendulum.DateTime] = pendulum.now,
) -> dict[str, str | bool | None]:
    """Resolve effective [start_date, end_date, initial_load] and block accidental backfills.

    Scheduled runs and manual/triggered runs left at the historical default
    (start_date=2017-08-17, end_date=None, initial_load=False) are clamped to a
    bounded 2-day window [today - 2d, today - 1d] so clicking Run without explicit
    backfill intent cannot trigger an unintended full-history load.
    """
    dag_run = context.get("dag_run")
    params = dict(context.get("params") or {})
    run_conf = dict(getattr(dag_run, "conf", None) or {})
    effective = {**params, **run_conf}

    initial_load = bool(effective.get("initial_load", False))
    start_date = effective.get("start_date") or DEFAULT_HISTORICAL_START_DATE
    end_date = effective.get("end_date")

    is_unbounded_default = (
        not initial_load
        and start_date == DEFAULT_HISTORICAL_START_DATE
        and end_date is None
    )

    if dag_run is not None and (
        getattr(dag_run, "run_type", None) == "scheduled" or is_unbounded_default
    ):
        today = now_fn("UTC").start_of("day")
        return {
            "start_date": today.subtract(days=2).to_date_string(),
            "end_date": today.subtract(days=1).to_date_string(),
            "initial_load": False,
        }

    return {
        "start_date": start_date,
        "end_date": end_date,
        "initial_load": initial_load,
    }


def extract_archive_partitions(archives: list[dict[str, str]]) -> list[str]:
    """Return sorted unique YYYY-MM partition keys referenced by archive descriptors."""
    partitions: set[str] = set()
    for item in archives:
        csv_name = item.get("csv_filename", "")
        match = ARCHIVE_PARTITION_PATTERN.match(csv_name)
        if match:
            partitions.add(match.group(1))
    return sorted(partitions)


def _fetch_expected_checksum(
    checksum_url: str,
    *,
    urlopen_fn: Callable[..., Any] = urlopen,
) -> str:
    """Download and validate the expected 64-character SHA-256 hex digest."""
    validate_binance_url(checksum_url)

    with urlopen_fn(checksum_url, timeout=60) as response:
        parts = response.read(1024).decode("utf-8").split()

    if not parts or not CHECKSUM_PATTERN.match(parts[0]):
        raise ValueError(f"Invalid checksum response from {checksum_url}")

    return parts[0].lower()


def _remote_archive_exists(
    url: str,
    *,
    urlopen_fn: Callable[..., Any] = urlopen,
) -> bool:
    """Check whether a remote archive exists on Binance Vision via HTTP HEAD."""
    from urllib.request import Request

    validate_binance_url(url)
    request = Request(url, method="HEAD")

    try:
        with urlopen_fn(request, timeout=30):
            return True
    except HTTPError as exc:
        if exc.code == 404:
            return False
        raise


def _verify_existing_zip(file_path: Path, expected_hash: str) -> None:
    """Verify SHA-256 of an existing ZIP; delete it on mismatch so retries recover."""
    sha256 = hashlib.sha256()

    with file_path.open("rb") as archive:
        while chunk := archive.read(CHUNK_SIZE):
            sha256.update(chunk)

    if sha256.hexdigest().lower() != expected_hash:
        file_path.unlink(missing_ok=True)
        raise ValueError(f"Checksum mismatch: {file_path.name}")

    logger.info("Checksum verified for existing ZIP: %s", file_path.name)


def _download_verified_zip(
    url: str,
    file_path: Path,
    expected_hash: str,
    *,
    urlopen_fn: Callable[..., Any] = urlopen,
) -> None:
    """Stream-download a ZIP into a temp file, hashing in a single pass."""
    logger.info("Downloading: %s", file_path.name)
    temp_path = file_path.with_suffix(".zip.tmp")
    sha256 = hashlib.sha256()

    try:
        with urlopen_fn(url, timeout=120) as response, temp_path.open("wb") as output:
            while chunk := response.read(CHUNK_SIZE):
                sha256.update(chunk)
                output.write(chunk)

        if sha256.hexdigest().lower() != expected_hash:
            raise ValueError(f"Checksum mismatch: {file_path.name}")

        temp_path.replace(file_path)
        logger.info("Downloaded and verified: %s", file_path.name)
    finally:
        temp_path.unlink(missing_ok=True)


def _extract_verified_csv(
    file_path: Path,
    csv_file: Path,
    csv_filename: str,
    *,
    max_extracted_bytes: int = MAX_EXTRACTED_BYTES,
) -> None:
    """Extract only the expected CSV atomically with path and size guards."""
    logger.info("Starting extraction: %s", file_path.name)
    temp_csv_file = csv_file.with_name(csv_file.name + ".tmp")

    try:
        with zipfile.ZipFile(file_path, "r") as archive:
            matching_members = []

            for member in archive.infolist():
                if member.is_dir():
                    continue

                member_path = Path(member.filename)

                if (
                    not member.filename
                    or member.filename.startswith("/")
                    or member_path.is_absolute()
                    or ".." in member_path.parts
                    or "\\" in member.filename
                    or member_path.name in ("", ".", "..")
                ):
                    raise ValueError(f"Unsafe ZIP member path: {member.filename}")

                if member_path.name == csv_filename:
                    matching_members.append(member)

            if len(matching_members) != 1:
                raise ValueError(
                    f"Expected exactly one {csv_filename} in archive, "
                    f"found {len(matching_members)}"
                )

            member = matching_members[0]

            if member.file_size > max_extracted_bytes:
                raise ValueError(
                    f"Archive member exceeds size limit: {member.file_size} bytes"
                )

            extracted_size = 0
            total_size = member.file_size
            last_logged = 0

            with archive.open(member) as source, temp_csv_file.open("wb") as target:
                while chunk := source.read(CHUNK_SIZE):
                    extracted_size += len(chunk)

                    if extracted_size > max_extracted_bytes:
                        raise ValueError(
                            f"Extracted file exceeds size limit: {csv_filename}"
                        )

                    target.write(chunk)

                    if (
                        extracted_size - last_logged >= LOG_INTERVAL
                        or extracted_size == total_size
                    ):
                        progress = (
                            extracted_size / total_size * 100 if total_size else 100
                        )
                        logger.info(
                            "%s: %.1f%% (%.2f GB)",
                            csv_filename,
                            progress,
                            extracted_size / (1024**3),
                        )
                        last_logged = extracted_size

            if extracted_size != total_size:
                raise ValueError(
                    f"Extracted size mismatch for {csv_filename}: "
                    f"expected {total_size}, got {extracted_size}"
                )

            temp_csv_file.replace(csv_file)
    finally:
        temp_csv_file.unlink(missing_ok=True)

    logger.info("Extraction completed: %s", csv_filename)


def _remote_bronze_path(csv_filename: str) -> str:
    """Build the container-relative ADLS Gen2 path for a Bronze historical CSV."""
    return f"{adls_storage.get_bronze_prefix()}/{csv_filename}"


def upload_bronze_csv_to_adls(
    csv_path: Path,
    *,
    adls_client: Any = None,
) -> str:
    """Upload a local Bronze CSV to ADLS Gen2 and prune the staging file unless configured."""
    client = adls_client if adls_client is not None else adls_storage.get_adls_client()
    if client is None:
        return str(csv_path)

    remote_path = _remote_bronze_path(csv_path.name)
    uri = client.upload_file(csv_path, remote_path)
    if not adls_storage.should_keep_local_bronze_copy():
        csv_path.unlink(missing_ok=True)
    return uri


def _cleanup_superseded_daily_csvs(
    csv_filename: str,
    *,
    data_dir: Path = DEFAULT_DATA_DIR,
    adls_client: Any = None,
) -> None:
    """Remove daily CSVs for a month once the consolidated monthly CSV lands."""
    match = MONTHLY_CSV_PATTERN.match(csv_filename)
    if not match:
        return

    month_prefix = f"{SYMBOL}-{INTERVAL}-{match.group(1)}-"
    for daily_csv in data_dir.glob(f"{month_prefix}*.csv"):
        daily_csv.unlink(missing_ok=True)
        logger.info("Removed superseded daily CSV: %s", daily_csv.name)

    if adls_client is not None:
        adls_client.delete_matching_prefix(
            adls_storage.get_bronze_prefix(), month_prefix, ".csv"
        )


def download_archive(
    url: str,
    filename: str,
    csv_filename: str,
    *,
    data_dir: Path = DEFAULT_DATA_DIR,
    urlopen_fn: Callable[..., Any] = urlopen,
    max_extracted_bytes: int = MAX_EXTRACTED_BYTES,
    adls_client: Any = None,
) -> None:
    """Download, SHA-256 verify, and atomically extract a Binance Vision CSV."""
    set_group_writable_umask()
    validate_binance_url(url)
    data_dir.mkdir(parents=True, exist_ok=True)

    client = adls_client if adls_client is not None else adls_storage.get_adls_client()
    file_path = data_dir / filename
    csv_file = data_dir / csv_filename

    if client is not None:
        remote_csv = _remote_bronze_path(csv_filename)
        if client.file_exists_nonempty(remote_csv):
            logger.info("Already present in ADLS Gen2: %s", remote_csv)
            if file_path.exists():
                file_path.unlink(missing_ok=True)
                logger.info("Deleted ZIP: %s", filename)
            if csv_file.exists() and not adls_storage.should_keep_local_bronze_copy():
                csv_file.unlink(missing_ok=True)
            _cleanup_superseded_daily_csvs(
                csv_filename, data_dir=data_dir, adls_client=client
            )
            return

        if not (csv_file.exists() and csv_file.stat().st_size > 0):
            expected_hash = _fetch_expected_checksum(
                url + ".CHECKSUM",
                urlopen_fn=urlopen_fn,
            )
            if file_path.exists():
                _verify_existing_zip(file_path, expected_hash)
            else:
                _download_verified_zip(
                    url, file_path, expected_hash, urlopen_fn=urlopen_fn
                )
            _extract_verified_csv(
                file_path,
                csv_file,
                csv_filename,
                max_extracted_bytes=max_extracted_bytes,
            )

        upload_bronze_csv_to_adls(csv_file, adls_client=client)
        file_path.unlink(missing_ok=True)
        logger.info("Deleted ZIP: %s", filename)
        _cleanup_superseded_daily_csvs(
            csv_filename, data_dir=data_dir, adls_client=client
        )
        return

    if csv_file.exists() and csv_file.stat().st_size > 0:
        logger.info("Already extracted: %s", csv_filename)

        if file_path.exists():
            file_path.unlink(missing_ok=True)
            logger.info("Deleted ZIP: %s", filename)

        _cleanup_superseded_daily_csvs(csv_filename, data_dir=data_dir)
        return

    expected_hash = _fetch_expected_checksum(
        url + ".CHECKSUM",
        urlopen_fn=urlopen_fn,
    )

    if file_path.exists():
        _verify_existing_zip(file_path, expected_hash)
    else:
        _download_verified_zip(url, file_path, expected_hash, urlopen_fn=urlopen_fn)

    _extract_verified_csv(
        file_path,
        csv_file,
        csv_filename,
        max_extracted_bytes=max_extracted_bytes,
    )

    file_path.unlink(missing_ok=True)
    logger.info("Deleted ZIP: %s", filename)

    _cleanup_superseded_daily_csvs(csv_filename, data_dir=data_dir)


def _append_daily_files(
    files: list[dict[str, str]],
    range_start: pendulum.DateTime,
    range_end: pendulum.DateTime,
) -> None:
    """Append daily archive descriptors for an inclusive UTC date range."""
    current_day = range_start

    while current_day <= range_end:
        day = current_day.format("YYYY-MM-DD")
        filename = f"{SYMBOL}-{INTERVAL}-{day}.zip"
        csv_filename = f"{SYMBOL}-{INTERVAL}-{day}.csv"

        files.append(
            {
                "url": DAILY_URL + filename,
                "filename": filename,
                "csv_filename": csv_filename,
            }
        )

        current_day = current_day.add(days=1)


def _needs_processing(
    filename: str,
    csv_filename: str,
    *,
    data_dir: Path = DEFAULT_DATA_DIR,
    adls_client: Any = None,
) -> bool:
    """Return True if CSV is missing/empty, ZIP is orphaned, or dailies exist."""
    if adls_client is not None:
        remote_csv = _remote_bronze_path(csv_filename)
        if not adls_client.file_exists_nonempty(remote_csv):
            return True
        if (data_dir / filename).exists():
            return True
        match = MONTHLY_CSV_PATTERN.match(csv_filename)
        if match:
            month_prefix = f"{SYMBOL}-{INTERVAL}-{match.group(1)}-"
            return bool(
                adls_client.list_matching_prefix(
                    adls_storage.get_bronze_prefix(), month_prefix, ".csv"
                )
            )
        return False

    csv_file = data_dir / csv_filename
    if not (csv_file.exists() and csv_file.stat().st_size > 0):
        return True

    if (data_dir / filename).exists():
        return True

    match = MONTHLY_CSV_PATTERN.match(csv_filename)
    if match:
        month_prefix = f"{SYMBOL}-{INTERVAL}-{match.group(1)}-"
        return any(data_dir.glob(f"{month_prefix}*.csv"))

    return False


def generate_file_list(
    context: dict[str, Any],
    *,
    data_dir: Path = DEFAULT_DATA_DIR,
    now_fn: Callable[[str], pendulum.DateTime] = pendulum.now,
    urlopen_fn: Callable[..., Any] = urlopen,
    include_existing: bool = False,
    adls_client: Any = None,
) -> list[dict[str, str]]:
    """Build archive inputs for a date range.

    By default, return only archives that still need downloading. Set
    include_existing=True for ingestion DAGs that must replay already downloaded
    CSVs after a failed or repeated Spark run.
    """
    params = context["params"]

    today = now_fn("UTC").start_of("day")
    yesterday = today.subtract(days=1)
    current_month_start = today.start_of("month")
    previous_month_start = current_month_start.subtract(months=1)

    start_date = pendulum.from_format(params["start_date"], "YYYY-MM-DD", tz="UTC")
    end_date = (
        pendulum.from_format(params["end_date"], "YYYY-MM-DD", tz="UTC")
        if params.get("end_date")
        else yesterday
    )

    if start_date > end_date:
        raise ValueError("start_date cannot be after end_date")

    files: list[dict[str, str]] = []

    # 1. Previous months: monthly archives (fall back to daily if not yet published)
    if start_date < current_month_start:
        monthly_end = min(
            end_date,
            current_month_start.subtract(days=1),
        )

        if start_date <= monthly_end:
            current_month = start_date.start_of("month")
            last_month = monthly_end.start_of("month")

            while current_month <= last_month:
                month = current_month.format("YYYY-MM")
                filename = f"{SYMBOL}-{INTERVAL}-{month}.zip"
                csv_filename = f"{SYMBOL}-{INTERVAL}-{month}.csv"
                monthly_url = MONTHLY_URL + filename

                if (
                    current_month == previous_month_start
                    and today.day <= MONTH_BOUNDARY_GRACE_DAYS
                    and not _remote_archive_exists(
                        monthly_url,
                        urlopen_fn=urlopen_fn,
                    )
                ):
                    logger.info(
                        "Monthly archive not yet published for %s; "
                        "falling back to daily archives",
                        month,
                    )
                    fallback_start = max(start_date, current_month)
                    fallback_end = min(
                        monthly_end,
                        current_month.add(months=1).subtract(days=1),
                    )
                    _append_daily_files(files, fallback_start, fallback_end)
                else:
                    files.append(
                        {
                            "url": monthly_url,
                            "filename": filename,
                            "csv_filename": csv_filename,
                        }
                    )

                current_month = current_month.add(months=1)

    # 2. Current month: daily archives through yesterday
    daily_start = max(start_date, current_month_start)
    daily_end = min(end_date, yesterday)
    _append_daily_files(files, daily_start, daily_end)

    client = (
        None
        if include_existing
        else (
            adls_client if adls_client is not None else adls_storage.get_adls_client()
        )
    )
    pending_files = [
        item
        for item in files
        if _needs_processing(
            item["filename"],
            item["csv_filename"],
            data_dir=data_dir,
            adls_client=client,
        )
    ]
    selected_files = files if include_existing else pending_files
    logger.info("Total files to process: %s", len(selected_files))
    return selected_files


def fetch_intraday_klines_csv(
    *,
    data_dir: Path = DEFAULT_DATA_DIR,
    now_fn: Callable[[str], pendulum.DateTime] = pendulum.now,
    urlopen_fn: Callable[..., Any] = urlopen,
    sleep_fn: Callable[[float], None] = time.sleep,
    max_retries: int = 3,
    api_url: str = BINANCE_API_KLINES_URL,
) -> Path | None:
    """Fetch closed 1-second BTCUSDT candles from 00:00 UTC today up to now.

    Writes an atomic 12-column headerless Binance CSV compatible with
    batch_historical_ingest.py, returning None if no closed candles exist yet today.
    """
    set_group_writable_umask()
    validate_binance_api_url(api_url)

    now_utc = now_fn("UTC")
    day_start = now_utc.start_of("day")
    day_start_ms = int(day_start.timestamp() * 1000)
    now_ms = int(now_utc.timestamp() * 1000)
    end_ms = now_ms - 1000

    if end_ms < day_start_ms:
        logger.info(
            "No closed intraday candles available yet for %s",
            day_start.to_date_string(),
        )
        return None

    rows: list[list[Any]] = []
    current_start_ms = day_start_ms

    while current_start_ms <= end_ms:
        query = urlencode(
            {
                "symbol": SYMBOL,
                "interval": INTERVAL,
                "startTime": current_start_ms,
                "endTime": end_ms,
                "limit": KLINES_API_LIMIT,
            }
        )
        request_url = f"{api_url}?{query}"
        validate_binance_api_url(request_url)

        batch: list[list[Any]] | None = None
        for attempt in range(1, max_retries + 1):
            try:
                request = Request(request_url, method="GET")
                with urlopen_fn(request, timeout=30) as response:
                    batch = json.loads(response.read().decode("utf-8"))
                break
            except HTTPError as exc:
                if exc.code in (429, 500, 502, 503, 504) and attempt < max_retries:
                    sleep_fn(float(2 ** (attempt - 1)))
                    continue
                raise
            except URLError:
                if attempt < max_retries:
                    sleep_fn(float(2 ** (attempt - 1)))
                    continue
                raise

        if not batch:
            break

        for candle in batch:
            if len(candle) < 12:
                continue
            close_time_ms = int(candle[6])
            if close_time_ms < now_ms:
                rows.append(candle[:12])

        last_open_time_ms = int(batch[-1][0])
        next_start_ms = last_open_time_ms + 1000
        if next_start_ms <= current_start_ms or len(batch) < KLINES_API_LIMIT:
            break
        current_start_ms = next_start_ms

    if not rows:
        logger.info(
            "No closed intraday candles returned for %s", day_start.to_date_string()
        )
        return None

    data_dir.mkdir(parents=True, exist_ok=True)
    csv_path = (
        data_dir / f"{SYMBOL}-{INTERVAL}-{day_start.to_date_string()}-intraday.csv"
    )
    temp_path = csv_path.with_name(csv_path.name + ".tmp")

    try:
        with temp_path.open("w", encoding="utf-8", newline="") as handle:
            writer = csv.writer(handle, lineterminator="\n")
            writer.writerows(rows)
        temp_path.replace(csv_path)
    finally:
        temp_path.unlink(missing_ok=True)

    logger.info("Wrote %s intraday candle(s) to %s", len(rows), csv_path.name)
    return csv_path
