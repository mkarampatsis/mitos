#!/usr/bin/env python3
"""Synchronize Greek DigiGov administrative procedures to MongoDB."""

from __future__ import annotations

import hashlib
import json
import logging
import os
import sys
import time
from datetime import datetime, timezone
from typing import Any

import requests
from pymongo import MongoClient, UpdateOne
from pymongo.errors import PyMongoError
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from dotenv import load_dotenv


load_dotenv()

API_BASE = os.getenv("DIGIGOV_API_BASE", "https://api.digigov.grnet.gr/v1")
print(f"Using DigiGov API base: {API_BASE}")
MONGO_URI = os.environ.get("MONGO_URI", "mongodb://localhost:27017")
DB_NAME = os.getenv("MONGODB_DATABASE", "digigov")
SERVICES_COLLECTION = os.getenv("MONGODB_SERVICES_COLLECTION", "services")
CHANGES_COLLECTION = os.getenv("MONGODB_CHANGES_COLLECTION", "changes")
PAGE_LIMIT = int(os.getenv("DIGIGOV_PAGE_LIMIT", "1000"))
DETAIL_DELAY = float(os.getenv("DIGIGOV_DETAIL_DELAY", "0.05"))
TIMEOUT = float(os.getenv("DIGIGOV_TIMEOUT", "30"))

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"), format="%(asctime)s %(levelname)s %(message)s"
)
logger = logging.getLogger("digigov_sync")


def make_session() -> requests.Session:
    session = requests.Session()
    retry = Retry(
        total=5,
        connect=5,
        read=5,
        backoff_factor=1,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=frozenset(["GET"]),
    )
    session.mount("https://", HTTPAdapter(max_retries=retry))
    session.mount("http://", HTTPAdapter(max_retries=retry))
    return session


def fetch_service_index(
    session: requests.Session,
) -> tuple[list[dict[str, Any]], int | None]:
    """Read every page. The first response's total is used as a completeness check."""
    all_rows: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    expected_total: int | None = None
    page = 1
    while True:
        response = session.get(
            f"{API_BASE}/services",
            params={"page": page, "limit": PAGE_LIMIT},
            timeout=TIMEOUT,
        )
        response.raise_for_status()
        body = response.json()
        if body.get("success") is False or not isinstance(body.get("data"), list):
            raise ValueError(f"Unexpected services response on page {page}")
        if expected_total is None and body.get("total") is not None:
            expected_total = int(body["total"])
        rows = body["data"]
        if not rows:
            break
        for row in rows:
            if "id" not in row:
                raise ValueError(f"Index row missing id on page {page}")
            sid = str(row["id"])
            if sid not in seen_ids:
                seen_ids.add(sid)
                all_rows.append(row)
        logger.info("Read index page %s (%s rows)", page, len(rows))
        next_page = body.get("next_page")
        if next_page in (None, False, ""):
            break
        page = int(next_page)
    if expected_total is not None and len(all_rows) < expected_total:
        raise RuntimeError(
            f"Incomplete index: fetched {len(all_rows)} of reported {expected_total}; no deletions will be inferred"
        )
    return all_rows, expected_total


def canonical_hash(value: Any) -> str:
    encoded = json.dumps(
        value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def fetch_detail(session: requests.Session, service_id: str) -> dict[str, Any]:
    response = session.get(
        f"{API_BASE}/services-extended/{service_id}", timeout=TIMEOUT
    )
    response.raise_for_status()
    body = response.json()
    if not isinstance(body, dict) or body.get("success") is False:
        raise ValueError(f"Invalid extended response for id {service_id}")
    # API versions may return the object directly or wrap it in data.
    detail = body.get("data", body)
    if isinstance(detail, list):
        if len(detail) != 1:
            raise ValueError(f"Unexpected detail list for id {service_id}")
        detail = detail[0]
    if not isinstance(detail, dict):
        raise ValueError(f"No detail object for id {service_id}")
    return detail


def log_change(
    changes: Any,
    *,
    service_id: str,
    change: str,
    status: str,
    old_hash: str | None = None,
    new_hash: str | None = None,
    old_data: Any = None,
    new_data: Any = None,
    run_id: str,
) -> None:
    now = datetime.now(timezone.utc)
    changes.insert_one(
        {
            "service_id": service_id,
            "change": change,  # new | updated | deleted
            "status": status,  # active | deleted
            "at": now,
            "at_utc": now.isoformat(),
            "run_id": run_id,
            "old_hash": old_hash,
            "new_hash": new_hash,
            "old_data": old_data,
            "new_data": new_data,
        }
    )


def synchronize() -> dict[str, int]:
    session = make_session()
    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=10000)
    stats = {"fetched": 0, "new": 0, "updated": 0, "deleted": 0, "unchanged": 0}
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    try:
        client.admin.command("ping")
        services = client[DB_NAME][SERVICES_COLLECTION]
        changes = client[DB_NAME][CHANGES_COLLECTION]
        # An index is a convenient lookup key; the service id remains in the document too.
        # Form Markos CosmosDB does not support unique indexes, so we cannot enforce uniqueness here.
        # services.create_index("service_id", unique=True)
        changes.create_index([("service_id", 1), ("at", -1)])

        index_rows, expected_total = fetch_service_index(session)
        stats["fetched"] = len(index_rows)
        logger.info(
            "Index complete: %s services (reported total: %s)",
            len(index_rows),
            expected_total,
        )
        fetched_ids: set[str] = set()

        for position, index_row in enumerate(index_rows, start=1):
            service_id = str(index_row["id"])
            fetched_ids.add(service_id)
            detail = fetch_detail(session, service_id)
            # Include the index summary in the stored record, since it contains fields
            # (such as localized titles) that can be absent in the extended payload.
            document = {**detail, "service_id": service_id, "index": index_row}
            digest = canonical_hash(document)
            previous = services.find_one({"service_id": service_id})
            now = datetime.now(timezone.utc)
            if previous is None:
                services.replace_one(
                    {"service_id": service_id},
                    {
                        **document,
                        "content_hash": digest,
                        "sync_status": "active",
                        "first_seen_at": now,
                        "last_seen_at": now,
                        "last_run_id": run_id,
                    },
                    upsert=True,
                )
                log_change(
                    changes,
                    service_id=service_id,
                    change="new",
                    status="active",
                    new_hash=digest,
                    new_data=document,
                    run_id=run_id,
                )
                stats["new"] += 1
            elif (
                previous.get("content_hash") != digest
                or previous.get("sync_status") == "deleted"
            ):
                services.replace_one(
                    {"service_id": service_id},
                    {
                        **document,
                        "content_hash": digest,
                        "sync_status": "active",
                        "first_seen_at": previous.get("first_seen_at", now),
                        "last_seen_at": now,
                        "last_run_id": run_id,
                    },
                    upsert=True,
                )
                log_change(
                    changes,
                    service_id=service_id,
                    change="updated",
                    status="active",
                    old_hash=previous.get("content_hash"),
                    new_hash=digest,
                    old_data={
                        k: v for k, v in previous.items() if not k.startswith("_")
                    },
                    new_data=document,
                    run_id=run_id,
                )
                stats["updated"] += 1
            else:
                services.update_one(
                    {"service_id": service_id},
                    {
                        "$set": {
                            "last_seen_at": now,
                            "last_run_id": run_id,
                            "index": index_row,
                        }
                    },
                )
                stats["unchanged"] += 1
            if position % 100 == 0 or position == len(index_rows):
                logger.info("Fetched details %s/%s", position, len(index_rows))
            if DETAIL_DELAY:
                time.sleep(DETAIL_DELAY)

        # Only infer deletion after every current ID's extended details were fetched.
        for previous in services.find(
            {"sync_status": {"$ne": "deleted"}}, {"service_id": 1, "content_hash": 1}
        ):
            service_id = str(previous["service_id"])
            if service_id not in fetched_ids:
                now = datetime.now(timezone.utc)
                services.update_one(
                    {"service_id": service_id},
                    {
                        "$set": {
                            "sync_status": "deleted",
                            "deleted_at": now,
                            "last_run_id": run_id,
                        }
                    },
                )
                log_change(
                    changes,
                    service_id=service_id,
                    change="deleted",
                    status="deleted",
                    old_hash=previous.get("content_hash"),
                    run_id=run_id,
                )
                stats["deleted"] += 1
        logger.info("Run %s finished: %s", run_id, stats)
        return stats
    finally:
        client.close()
        session.close()


if __name__ == "__main__":
    try:
        synchronize()
    except (requests.RequestException, PyMongoError, ValueError, RuntimeError) as exc:
        logger.exception("Synchronization failed: %s", exc)
        sys.exit(1)
