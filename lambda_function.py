"""
Verkada Thumbnail Dashboard Backend for AWS Lambda

Features:
- Scheduled thumbnail pulls every 15 minutes, with user-selectable effective intervals: 15/30/45/60 minutes.
- Pulls latest Verkada thumbnail for each camera.
- Stores stable latest images in S3 at latest/<camera-slug>.jpg.
- Optionally stores historical images in S3 at history/<camera-slug>/YYYY/MM/DD/HH-MM-SS.jpg.
- Stores camera status, last pulled/uploaded time, and errors in DynamoDB.
- Provides simple API endpoints for the web dashboard:
  GET  /status
  POST /config      {"interval_minutes": 15|30|45|60}
  POST /run-now

Required environment variables:
- VERKADA_API_KEY
- S3_BUCKET
- STATUS_TABLE
- CAMERA_CONFIG_JSON
- PUBLIC_IMAGE_BASE_URL, e.g. https://abc123.cloudfront.net

Optional environment variables:
- VERKADA_REGION: default api
- THUMBNAIL_RESOLUTION: low-res or hi-res, default low-res
- SAVE_HISTORY: true/false, default true
- DEFAULT_INTERVAL_MINUTES: default 15
"""

import base64
import json
import os
import re
import time
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Dict, List, Optional, Tuple
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

import boto3
from boto3.dynamodb.conditions import Key

s3 = boto3.client("s3")
dynamodb = boto3.resource("dynamodb")

ALLOWED_INTERVALS = {15, 30, 45, 60}
CONFIG_PK = "CONFIG"


def now_utc() -> datetime:
    return datetime.now(timezone.utc)


def iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def parse_iso(value: Optional[str]) -> Optional[datetime]:
    if not value:
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except Exception:
        return None


def json_default(value: Any) -> Any:
    if isinstance(value, Decimal):
        if value % 1 == 0:
            return int(value)
        return float(value)
    raise TypeError(f"Object of type {type(value).__name__} is not JSON serializable")


def response(status_code: int, body: Any) -> Dict[str, Any]:
    return {
        "statusCode": status_code,
        "headers": {
            "Content-Type": "application/json",
            "Access-Control-Allow-Origin": "*",
            "Access-Control-Allow-Headers": "Content-Type,Authorization",
            "Access-Control-Allow-Methods": "GET,POST,OPTIONS",
        },
        "body": json.dumps(body, default=json_default),
    }


def env_required(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(f"Missing required environment variable: {name}")
    return value


def slugify(value: str) -> str:
    value = value.strip().lower()
    value = re.sub(r"[^a-z0-9]+", "-", value)
    value = re.sub(r"^-+|-+$", "", value)
    return value or "camera"


def table():
    return dynamodb.Table(env_required("STATUS_TABLE"))


def load_camera_config() -> List[Dict[str, str]]:
    raw = env_required("CAMERA_CONFIG_JSON")
    try:
        cameras = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise RuntimeError("CAMERA_CONFIG_JSON must be valid JSON") from exc

    if not isinstance(cameras, list) or not cameras:
        raise RuntimeError("CAMERA_CONFIG_JSON must be a non-empty JSON list")

    normalized = []
    used_slugs = set()
    for idx, camera in enumerate(cameras, start=1):
        if not isinstance(camera, dict) or not camera.get("id"):
            raise RuntimeError(f"Camera entry #{idx} must include an 'id'")

        camera_id = str(camera["id"]).strip()
        camera_name = str(camera.get("name") or f"camera-{idx:02d}").strip()
        slug = slugify(str(camera.get("slug") or camera_name))

        original_slug = slug
        suffix = 2
        while slug in used_slugs:
            slug = f"{original_slug}-{suffix}"
            suffix += 1
        used_slugs.add(slug)

        normalized.append({"id": camera_id, "name": camera_name, "slug": slug})

    return normalized


def get_config() -> Dict[str, Any]:
    default_interval = int(os.environ.get("DEFAULT_INTERVAL_MINUTES", "15"))
    if default_interval not in ALLOWED_INTERVALS:
        default_interval = 15

    item = table().get_item(Key={"pk": CONFIG_PK}).get("Item") or {}
    interval = int(item.get("interval_minutes", default_interval))
    if interval not in ALLOWED_INTERVALS:
        interval = default_interval

    return {
        "interval_minutes": interval,
        "updated_at_utc": item.get("updated_at_utc"),
    }


def set_config(interval_minutes: int) -> Dict[str, Any]:
    if interval_minutes not in ALLOWED_INTERVALS:
        raise ValueError("interval_minutes must be one of 15, 30, 45, or 60")
    updated_at = iso(now_utc())
    table().put_item(Item={"pk": CONFIG_PK, "interval_minutes": interval_minutes, "updated_at_utc": updated_at})
    return {"interval_minutes": interval_minutes, "updated_at_utc": updated_at}


def get_verkada_token(api_key: str, region: str) -> str:
    request = Request(
        f"https://{region}.verkada.com/token",
        method="POST",
        headers={"x-api-key": api_key, "Content-Type": "application/json"},
        data=b"{}",
    )
    with urlopen(request, timeout=20) as r:
        data = json.loads(r.read().decode("utf-8"))
    token = data.get("token") or data.get("access_token") or data.get("jwt")
    if not token:
        raise RuntimeError(f"Token response did not include token/access_token/jwt. Keys: {list(data.keys())}")
    return token


def get_latest_thumbnail(camera_id: str, token: str, region: str, resolution: str) -> bytes:
    params = urlencode({"camera_id": camera_id, "resolution": resolution})
    request = Request(
        f"https://{region}.verkada.com/cameras/v1/footage/thumbnails/latest?{params}",
        method="GET",
        headers={"Authorization": f"Bearer {token}"},
    )
    with urlopen(request, timeout=30) as r:
        content_type = r.headers.get("Content-Type", "")
        body = r.read()
    if not body or ("image" not in content_type.lower() and not body.startswith(b"\xff\xd8")):
        raise RuntimeError(f"Unexpected thumbnail response for camera {camera_id}. Content-Type={content_type}")
    return body


def put_image(bucket: str, key: str, image_bytes: bytes) -> None:
    s3.put_object(
        Bucket=bucket,
        Key=key,
        Body=image_bytes,
        ContentType="image/jpeg",
        CacheControl="no-cache, max-age=0",
    )


def get_last_successful_pull() -> Optional[datetime]:
    item = table().get_item(Key={"pk": "SYSTEM"}).get("Item") or {}
    return parse_iso(item.get("last_successful_pull_utc"))


def save_system_pull(timestamp: str, summary: Dict[str, Any]) -> None:
    table().put_item(
        Item={
            "pk": "SYSTEM",
            "last_successful_pull_utc": timestamp,
            "last_summary": summary,
        }
    )


def should_run(config: Dict[str, Any], force: bool) -> Tuple[bool, str]:
    if force:
        return True, "forced"
    last = get_last_successful_pull()
    if not last:
        return True, "no previous successful pull"
    elapsed_seconds = (now_utc() - last).total_seconds()
    interval_seconds = int(config["interval_minutes"]) * 60
    if elapsed_seconds >= interval_seconds - 10:
        return True, f"interval elapsed: {elapsed_seconds:.0f}s"
    return False, f"waiting for configured interval: {elapsed_seconds:.0f}s/{interval_seconds}s"


def save_camera_status(camera: Dict[str, str], status: Dict[str, Any]) -> None:
    item = {
        "pk": f"CAMERA#{camera['slug']}",
        "camera_id": camera["id"],
        "camera_name": camera["name"],
        "camera_slug": camera["slug"],
        **status,
    }
    table().put_item(Item=item)


def pull_thumbnails(force: bool = False) -> Dict[str, Any]:
    bucket = env_required("S3_BUCKET")
    api_key = env_required("VERKADA_API_KEY")
    public_base = env_required("PUBLIC_IMAGE_BASE_URL").rstrip("/")
    cameras = load_camera_config()
    config = get_config()

    run, reason = should_run(config, force)
    if not run:
        return {
            "ok": True,
            "skipped": True,
            "reason": reason,
            "config": config,
            "camera_count": len(cameras),
        }

    started = now_utc()
    timestamp_path = started.strftime("%Y/%m/%d/%H-%M-%S")
    started_text = iso(started)

    region = os.environ.get("VERKADA_REGION", "api").strip() or "api"
    resolution = os.environ.get("THUMBNAIL_RESOLUTION", "low-res").strip()
    save_history = os.environ.get("SAVE_HISTORY", "true").strip().lower() == "true"
    if resolution not in {"low-res", "hi-res"}:
        raise RuntimeError("THUMBNAIL_RESOLUTION must be low-res or hi-res")

    token = get_verkada_token(api_key, region)
    results = []

    for camera in cameras:
        camera_started = time.time()
        latest_key = f"latest/{camera['slug']}.jpg"
        latest_url = f"{public_base}/{latest_key}"
        result = {
            "camera_id": camera["id"],
            "camera_name": camera["name"],
            "camera_slug": camera["slug"],
            "latest_key": latest_key,
            "latest_url": latest_url,
            "ok": False,
        }
        try:
            image = get_latest_thumbnail(camera["id"], token, region, resolution)
            put_image(bucket, latest_key, image)
            status = {
                "ok": True,
                "status": "current",
                "last_pulled_utc": started_text,
                "last_uploaded_utc": started_text,
                "latest_key": latest_key,
                "latest_url": latest_url,
                "image_bytes": len(image),
                "duration_ms": round((time.time() - camera_started) * 1000),
                "error": "",
            }
            if save_history:
                history_key = f"history/{camera['slug']}/{timestamp_path}.jpg"
                put_image(bucket, history_key, image)
                status["history_key"] = history_key
            save_camera_status(camera, status)
            result.update(status)
        except (HTTPError, URLError, RuntimeError, Exception) as exc:
            status = {
                "ok": False,
                "status": "failed",
                "last_attempt_utc": started_text,
                "latest_key": latest_key,
                "latest_url": latest_url,
                "duration_ms": round((time.time() - camera_started) * 1000),
                "error": str(exc),
            }
            save_camera_status(camera, status)
            result.update(status)
            print(json.dumps({"level": "error", **result}))
        results.append(result)

    success_count = sum(1 for r in results if r.get("ok"))
    failure_count = len(results) - success_count
    summary = {
        "ok": failure_count == 0,
        "skipped": False,
        "reason": reason,
        "started_utc": started_text,
        "interval_minutes": config["interval_minutes"],
        "camera_count": len(cameras),
        "success_count": success_count,
        "failure_count": failure_count,
        "results": results,
    }
    if success_count > 0:
        save_system_pull(started_text, summary)
    print(json.dumps(summary))
    return summary


def list_status() -> Dict[str, Any]:
    cameras = load_camera_config()
    config = get_config()
    items_by_slug = {}
    for camera in cameras:
        item = table().get_item(Key={"pk": f"CAMERA#{camera['slug']}"}).get("Item")
        if item:
            items_by_slug[camera["slug"]] = item

    now_dt = now_utc()
    camera_rows = []
    for camera in cameras:
        item = items_by_slug.get(camera["slug"], {})
        last_upload = parse_iso(item.get("last_uploaded_utc"))
        status = item.get("status") or "not_yet_run"
        if last_upload:
            age_minutes = round((now_dt - last_upload).total_seconds() / 60, 1)
            if item.get("ok") and age_minutes <= int(config["interval_minutes"]) + 20:
                status = "current"
            elif item.get("ok"):
                status = "stale"
        else:
            age_minutes = None
        camera_rows.append({
            "camera_id": camera["id"],
            "camera_name": camera["name"],
            "camera_slug": camera["slug"],
            "status": status,
            "ok": bool(item.get("ok", False)),
            "last_pulled_utc": item.get("last_pulled_utc"),
            "last_uploaded_utc": item.get("last_uploaded_utc"),
            "last_attempt_utc": item.get("last_attempt_utc"),
            "age_minutes": age_minutes,
            "latest_url": item.get("latest_url") or f"{env_required('PUBLIC_IMAGE_BASE_URL').rstrip('/')}/latest/{camera['slug']}.jpg",
            "error": item.get("error", ""),
        })

    system = table().get_item(Key={"pk": "SYSTEM"}).get("Item") or {}
    return {
        "config": config,
        "system": system,
        "generated_at_utc": iso(now_dt),
        "cameras": camera_rows,
    }


def parse_api_event(event: Dict[str, Any]) -> Tuple[str, str, Dict[str, Any]]:
    method = (event.get("requestContext", {}).get("http", {}).get("method") or event.get("httpMethod") or "").upper()
    path = event.get("rawPath") or event.get("path") or "/"
    body_raw = event.get("body")
    body = {}
    if body_raw:
        if event.get("isBase64Encoded"):
            body_raw = base64.b64decode(body_raw).decode("utf-8")
        try:
            body = json.loads(body_raw)
        except json.JSONDecodeError:
            body = {}
    return method, path, body


def handle_api(event: Dict[str, Any]) -> Dict[str, Any]:
    method, path, body = parse_api_event(event)
    if method == "OPTIONS":
        return response(200, {"ok": True})
    if method == "GET" and path.endswith("/status"):
        return response(200, list_status())
    if method == "POST" and path.endswith("/config"):
        try:
            interval = int(body.get("interval_minutes"))
            return response(200, {"ok": True, "config": set_config(interval)})
        except Exception as exc:
            return response(400, {"ok": False, "error": str(exc)})
    if method == "POST" and path.endswith("/run-now"):
        try:
            return response(200, pull_thumbnails(force=True))
        except Exception as exc:
            return response(500, {"ok": False, "error": str(exc)})
    return response(404, {"ok": False, "error": f"No route for {method} {path}"})


def lambda_handler(event: Dict[str, Any], context: Any) -> Dict[str, Any]:
    # API Gateway / Function URL style events include requestContext.http or httpMethod.
    if event.get("requestContext") or event.get("httpMethod"):
        return handle_api(event)

    # Scheduled EventBridge run.
    return pull_thumbnails(force=False)
