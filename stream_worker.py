#!/usr/bin/env python3
"""Generic zero-disk Hugging Face -> S3/OSS multipart streaming worker.

All bucket, prefix, manifest, and credential settings are injected via environment variables.
Supports cross-session Multipart Upload resume and optimistic lock coordination.
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import http.client
import json
import os
import random
import socket
import ssl
import sys
import threading
import time
import urllib.parse
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor, as_completed

try:
    import certifi
    CA_FILE = certifi.where()
except Exception:
    CA_FILE = None

OSS_BUCKET = os.environ.get("OSS_BUCKET", "").strip()
OSS_ENDPOINT = os.environ.get("OSS_ENDPOINT", "").strip()
OSS_PREFIX = os.environ.get("OSS_PREFIX", "").strip().strip("/")
OSS_AK = os.environ.get("OSS_AK", "").strip()
OSS_SK = os.environ.get("OSS_SK", "").strip()
HF_TOKEN = os.environ.get("HF_TOKEN", "").strip()
MANIFEST_KEY = os.environ.get("MANIFEST_KEY", "").strip()
OBS_SUBDIR = os.environ.get("OBS_SUBDIR", "AgiBotWorld-Beta/observations/").strip()
PARAM_SUBDIR = os.environ.get("PARAM_SUBDIR", "AgiBotWorld-Beta/parameters/").strip()

PART_SIZE = int(os.environ.get("PART_MB", "16")) * 1024 * 1024
CONCURRENCY = int(os.environ.get("CONCURRENCY", "12"))
LOCK_TTL_SEC = int(os.environ.get("LOCK_TTL_SEC", "360"))
MAX_RUNTIME_SEC = int(os.environ.get("MAX_RUNTIME_SEC", "19500"))  # 5h25m graceful stop for CI runners

WORKER_ID = os.environ.get("WORKER_ID", f"{socket.gethostname()}-{random.randint(1000, 9999)}")
BOOT_TS = time.time()

SSL_CTX = ssl.create_default_context(cafile=CA_FILE) if CA_FILE else ssl.create_default_context()
_TLS_LOCAL = threading.local()


def log(msg: str) -> None:
    print(f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] [{WORKER_ID}] {msg}", flush=True)


def time_left() -> float:
    return MAX_RUNTIME_SEC - (time.time() - BOOT_TS)


def gmt_now() -> str:
    return time.strftime("%a, %d %b %Y %H:%M:%S GMT", time.gmtime())


def _get_oss_conn(timeout: float) -> http.client.HTTPSConnection:
    conn = getattr(_TLS_LOCAL, "oss_conn", None)
    if conn is None:
        conn = http.client.HTTPSConnection(OSS_ENDPOINT, timeout=timeout, context=SSL_CTX)
        _TLS_LOCAL.oss_conn = conn
    else:
        conn.timeout = timeout
    return conn


def _drop_oss_conn() -> None:
    conn = getattr(_TLS_LOCAL, "oss_conn", None)
    if conn is not None:
        _TLS_LOCAL.oss_conn = None
        try:
            conn.close()
        except Exception:
            pass


def oss_sign(method: str, content_md5: str, content_type: str, date: str, canonical_resource: str) -> str:
    s = f"{method}\n{content_md5}\n{content_type}\n{date}\n{canonical_resource}"
    digest = hmac.new(OSS_SK.encode("utf-8"), s.encode("utf-8"), hashlib.sha1).digest()
    return base64.b64encode(digest).decode("ascii")


def oss_call(
    method: str,
    http_path: str,
    canonical_resource: str,
    body: bytes | None = None,
    content_type: str = "",
    timeout: float = 120.0,
    allow_404: bool = False,
) -> tuple[int, dict[str, str], bytes]:
    last_err = None
    for attempt in range(1, 6):
        try:
            date = gmt_now()
            sig = oss_sign(method, "", content_type, date, canonical_resource)
            headers = {
                "Host": OSS_ENDPOINT,
                "Date": date,
                "Authorization": f"OSS {OSS_AK}:{sig}",
                "Connection": "keep-alive",
            }
            if content_type:
                headers["Content-Type"] = content_type
            if body is not None:
                headers["Content-Length"] = str(len(body))
            conn = _get_oss_conn(timeout)
            conn.request(method, http_path, body=body, headers=headers)
            resp = conn.getresponse()
            data = resp.read() if method != "HEAD" else b""
            if method == "HEAD":
                resp.read()
            hdrs = {k.lower(): v for k, v in resp.getheaders()}
            if hdrs.get("connection", "").lower() == "close":
                _drop_oss_conn()
            if resp.status == 404 and allow_404:
                return 404, hdrs, data
            if 200 <= resp.status < 300:
                return resp.status, hdrs, data
            _drop_oss_conn()
            last_err = RuntimeError(f"OSS {method} -> {resp.status}: {data[:200]!r}")
            if resp.status in (400, 403) and b"InvalidPart" not in data and b"RequestTimeTooSkewed" not in data:
                raise last_err
        except Exception as e:
            _drop_oss_conn()
            last_err = e
        time.sleep(min(20.0, 1.5 * attempt))
    raise last_err  # type: ignore[misc]


def oss_head_size(key: str) -> int | None:
    qkey = "/" + urllib.parse.quote(key, safe="/")
    st, hdrs, _ = oss_call("HEAD", qkey, f"/{OSS_BUCKET}/{key}", timeout=25.0, allow_404=True)
    if st == 404:
        return None
    return int(hdrs.get("content-length", "0"))


def oss_get_bytes(key: str, allow_404: bool = False) -> bytes | None:
    qkey = "/" + urllib.parse.quote(key, safe="/")
    st, _, data = oss_call("GET", qkey, f"/{OSS_BUCKET}/{key}", timeout=45.0, allow_404=allow_404)
    if st == 404:
        return None
    return data


def oss_put_json(key: str, obj: dict) -> None:
    qkey = "/" + urllib.parse.quote(key, safe="/")
    raw = json.dumps(obj, ensure_ascii=False).encode("utf-8")
    oss_call("PUT", qkey, f"/{OSS_BUCKET}/{key}", body=raw, content_type="application/json", timeout=30.0)


def oss_list_prefix(prefix: str) -> dict[str, int]:
    out: dict[str, int] = {}
    marker = ""
    while True:
        q = f"/?prefix={urllib.parse.quote(prefix)}&max-keys=1000"
        if marker:
            q += f"&marker={urllib.parse.quote(marker)}"
        _, _, xml_bytes = oss_call("GET", q, f"/{OSS_BUCKET}/", timeout=45.0)
        root = ET.fromstring(xml_bytes)
        for c in root.findall("Contents"):
            k = c.findtext("Key")
            sz = int(c.findtext("Size") or "0")
            if k:
                out[k] = sz
        if (root.findtext("IsTruncated") or "").lower() == "true":
            marker = root.findtext("NextMarker") or ""
            if not marker:
                break
        else:
            break
    return out


def oss_find_existing_upload(key: str) -> str | None:
    q = f"/?uploads&prefix={urllib.parse.quote(key)}&max-uploads=20"
    _, _, xml_bytes = oss_call("GET", q, f"/{OSS_BUCKET}/?uploads", timeout=30.0)
    root = ET.fromstring(xml_bytes)
    candidates = []
    for up in root.findall("Upload"):
        if up.findtext("Key") == key:
            uid = up.findtext("UploadId")
            init_ts = up.findtext("Initiated") or ""
            if uid:
                candidates.append((init_ts, uid))
    if not candidates:
        return None
    candidates.sort()
    return candidates[-1][1]


def oss_list_uploaded_parts(key: str, upload_id: str) -> dict[int, tuple[str, int]]:
    parts: dict[int, tuple[str, int]] = {}
    marker = "0"
    qkey = "/" + urllib.parse.quote(key, safe="/")
    while True:
        http_p = f"{qkey}?uploadId={urllib.parse.quote(upload_id)}&max-parts=1000&part-number-marker={marker}"
        can_r = f"/{OSS_BUCKET}/{key}?uploadId={upload_id}"
        st, _, xml_bytes = oss_call("GET", http_p, can_r, timeout=35.0, allow_404=True)
        if st == 404:
            return {}
        root = ET.fromstring(xml_bytes)
        for p in root.findall("Part"):
            pnum = int(p.findtext("PartNumber") or "0")
            etag = (p.findtext("ETag") or "").strip()
            psz = int(p.findtext("Size") or "0")
            if pnum > 0 and etag:
                parts[pnum] = (etag, psz)
        if (root.findtext("IsTruncated") or "").lower() == "true":
            marker = root.findtext("NextPartNumberMarker") or ""
            if not marker:
                break
        else:
            break
    return parts


def oss_init_multipart(key: str) -> str:
    qkey = "/" + urllib.parse.quote(key, safe="/")
    _, _, xml_bytes = oss_call(
        "POST",
        f"{qkey}?uploads",
        f"/{OSS_BUCKET}/{key}?uploads",
        body=b"",
        content_type="application/octet-stream",
        timeout=30.0,
    )
    uid = ET.fromstring(xml_bytes).findtext("UploadId")
    if not uid:
        raise RuntimeError("Failed to obtain UploadId")
    return uid


def oss_complete_multipart(key: str, upload_id: str, etags: dict[int, str]) -> None:
    qkey = "/" + urllib.parse.quote(key, safe="/")
    items = ["<CompleteMultipartUpload>"]
    for pnum in sorted(etags):
        items.append(f"<Part><PartNumber>{pnum}</PartNumber><ETag>{etags[pnum]}</ETag></Part>")
    items.append("</CompleteMultipartUpload>")
    payload = "".join(items).encode("utf-8")
    oss_call(
        "POST",
        f"{qkey}?uploadId={urllib.parse.quote(upload_id)}",
        f"/{OSS_BUCKET}/{key}?uploadId={upload_id}",
        body=payload,
        content_type="application/xml",
        timeout=120.0,
    )


class SignedUrlCache:
    def __init__(self, repo_id: str, revision: str, rel_path: str):
        self.repo_id = repo_id
        self.revision = revision
        self.rel_path = rel_path
        self._lock = threading.Lock()
        self._url = ""
        self._ts = 0.0

    def get(self, force_refresh: bool = False) -> str:
        with self._lock:
            if not force_refresh and self._url and (time.time() - self._ts < 2400):
                return self._url
            url = self._resolve()
            self._url = url
            self._ts = time.time()
            return url

    def _resolve(self) -> str:
        path = f"/datasets/{self.repo_id}/resolve/{self.revision}/{urllib.parse.quote(self.rel_path, safe='/')}"
        cur_host = "huggingface.co"
        cur_path = path
        for _ in range(5):
            conn = http.client.HTTPSConnection(cur_host, timeout=30.0, context=SSL_CTX)
            try:
                hdrs = {"User-Agent": "stream-sync/1.0", "Range": "bytes=0-0"}
                if cur_host.endswith("huggingface.co") and HF_TOKEN:
                    hdrs["Authorization"] = f"Bearer {HF_TOKEN}"
                conn.request("GET", cur_path, headers=hdrs)
                resp = conn.getresponse()
                loc = resp.getheader("Location")
                resp.read(64)
                if resp.status in (301, 302, 303, 307, 308) and loc:
                    u = urllib.parse.urlsplit(loc)
                    if not u.netloc:
                        cur_path = loc
                        continue
                    if u.netloc.endswith("huggingface.co"):
                        cur_host = u.netloc
                        cur_path = u.path + (f"?{u.query}" if u.query else "")
                        continue
                    return loc
                if resp.status in (200, 206):
                    return f"https://{cur_host}{cur_path}"
                raise RuntimeError(f"HF resolve HTTP {resp.status}")
            finally:
                conn.close()
        raise RuntimeError("Too many redirects")


def fetch_hf_range(url_cache: SignedUrlCache, start: int, end: int) -> bytes:
    expected = end - start + 1
    force = False
    last_err = None
    for attempt in range(1, 7):
        conn = None
        try:
            signed_url = url_cache.get(force_refresh=force)
            force = False
            u = urllib.parse.urlsplit(signed_url)
            req_path = u.path + (f"?{u.query}" if u.query else "")
            conn = http.client.HTTPSConnection(u.netloc, timeout=90.0, context=SSL_CTX)
            hdrs = {"Range": f"bytes={start}-{end}", "User-Agent": "stream-sync/1.0"}
            if u.netloc.endswith("huggingface.co") and HF_TOKEN:
                hdrs["Authorization"] = f"Bearer {HF_TOKEN}"
            conn.request("GET", req_path, headers=hdrs)
            resp = conn.getresponse()
            if resp.status in (401, 403):
                force = True
                raise RuntimeError(f"CDN token expired ({resp.status})")
            if resp.status not in (200, 206):
                raise RuntimeError(f"HF CDN HTTP {resp.status}")
            chunks = []
            while True:
                buf = resp.read(524288)
                if not buf:
                    break
                chunks.append(buf)
            data = b"".join(chunks)
            if resp.status == 200 and start == 0 and len(data) >= expected:
                data = data[:expected]
            if len(data) != expected:
                raise RuntimeError(f"Short read {len(data)} != {expected}")
            return data
        except Exception as e:
            last_err = e
        finally:
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass
        time.sleep(min(15.0, 1.5 * attempt))
    raise RuntimeError(f"HF fetch failed bytes={start}-{end}: {last_err}")


def lock_key_for(dst_rel: str) -> str:
    h = hashlib.sha1(dst_rel.encode("utf-8")).hexdigest()[:20]
    return f"{OSS_PREFIX}/_pipeline/cloud_relay/locks/{h}.json"


def worker_hb_key() -> str:
    return f"{OSS_PREFIX}/_pipeline/cloud_relay/workers/{WORKER_ID}.json"


def try_claim_task(row: dict) -> tuple[bool, str | None]:
    dst_rel = row["dst_rel"]
    target_key = f"{OSS_PREFIX}/{dst_rel}"
    expect_size = int(row["size"])
    if oss_head_size(target_key) == expect_size:
        return False, None

    lkey = lock_key_for(dst_rel)
    prev_uid = None
    raw = oss_get_bytes(lkey, allow_404=True)
    now = time.time()
    if raw:
        try:
            info = json.loads(raw.decode("utf-8"))
            if info.get("status") == "done" and oss_head_size(target_key) == expect_size:
                return False, None
            age = now - float(info.get("updated_at", 0))
            if info.get("status") == "running" and info.get("worker_id") != WORKER_ID and age < LOCK_TTL_SEC:
                return False, None
            prev_uid = info.get("upload_id")
        except Exception:
            pass

    oss_put_json(lkey, {
        "worker_id": WORKER_ID,
        "dst_rel": dst_rel,
        "size": expect_size,
        "upload_id": prev_uid,
        "status": "running",
        "updated_at": now,
    })
    time.sleep(1.8 + random.random() * 0.8)
    verify_raw = oss_get_bytes(lkey, allow_404=True)
    if not verify_raw:
        return False, None
    if json.loads(verify_raw.decode("utf-8")).get("worker_id") != WORKER_ID:
        return False, None
    return True, prev_uid


def transfer_file(row: dict, prev_uid: str | None, stats: dict) -> bool:
    """Returns True if completed, False if paused gracefully due to MAX_RUNTIME_SEC."""
    repo_id = row["repo_id"]
    revision = row.get("revision", "main")
    rel_path = row["rel_path"]
    dst_rel = row["dst_rel"]
    total_size = int(row["size"])
    target_key = f"{OSS_PREFIX}/{dst_rel}"
    lkey = lock_key_for(dst_rel)
    url_cache = SignedUrlCache(repo_id, revision, rel_path)

    if total_size <= PART_SIZE:
        data = fetch_hf_range(url_cache, 0, total_size - 1) if total_size > 0 else b""
        qkey = "/" + urllib.parse.quote(target_key, safe="/")
        oss_call("PUT", qkey, f"/{OSS_BUCKET}/{target_key}", body=data, content_type="application/octet-stream")
        oss_put_json(lkey, {"worker_id": WORKER_ID, "dst_rel": dst_rel, "size": total_size, "status": "done", "updated_at": time.time()})
        stats["files_done"] += 1
        stats["bytes_done"] += total_size
        return True

    total_parts = (total_size + PART_SIZE - 1) // PART_SIZE
    upload_id = prev_uid or oss_find_existing_upload(target_key)
    etags: dict[int, str] = {}

    if upload_id:
        existing_parts = oss_list_uploaded_parts(target_key, upload_id)
        for pnum, (etag, psz) in existing_parts.items():
            start = (pnum - 1) * PART_SIZE
            end = min(total_size, start + PART_SIZE) - 1
            if psz == (end - start + 1):
                etags[pnum] = etag
        if existing_parts and not etags:
            upload_id = None

    if not upload_id:
        upload_id = oss_init_multipart(target_key)

    todo_parts = [p for p in range(1, total_parts + 1) if p not in etags]
    log(f"START {rel_path} ({total_size/1024**3:.2f} GiB) resumed={len(etags)}/{total_parts} todo={len(todo_parts)}")

    oss_put_json(lkey, {
        "worker_id": WORKER_ID,
        "dst_rel": dst_rel,
        "size": total_size,
        "upload_id": upload_id,
        "done_parts": len(etags),
        "total_parts": total_parts,
        "status": "running",
        "updated_at": time.time(),
    })

    t_start = time.time()
    bytes_this_run = 0
    last_hb = time.time()
    part_lock = threading.Lock()
    qkey = "/" + urllib.parse.quote(target_key, safe="/")
    graceful_stop = False

    def do_part(pnum: int) -> tuple[int, str, int]:
        start = (pnum - 1) * PART_SIZE
        end = min(total_size, start + PART_SIZE) - 1
        chunk = fetch_hf_range(url_cache, start, end)
        http_p = f"{qkey}?partNumber={pnum}&uploadId={urllib.parse.quote(upload_id)}"
        can_r = f"/{OSS_BUCKET}/{target_key}?partNumber={pnum}&uploadId={upload_id}"
        _, hdrs, _ = oss_call("PUT", http_p, can_r, body=chunk, content_type="application/octet-stream", timeout=150.0)
        etag = hdrs.get("etag", "").strip()
        if not etag:
            raise RuntimeError(f"Empty ETag on part {pnum}")
        return pnum, etag, len(chunk)

    with ThreadPoolExecutor(max_workers=CONCURRENCY) as pool:
        it = iter(todo_parts)
        inflight = {}
        for _ in range(min(CONCURRENCY * 2, len(todo_parts))):
            p = next(it, None)
            if p is not None:
                inflight[pool.submit(do_part, p)] = p

        while inflight:
            done_future = next(as_completed(inflight))
            inflight.pop(done_future)
            if time_left() > 120:
                nxt = next(it, None)
                if nxt is not None:
                    inflight[pool.submit(do_part, nxt)] = nxt
            else:
                graceful_stop = True

            pnum, etag, nbytes = done_future.result()
            now = time.time()
            should_report = False
            with part_lock:
                etags[pnum] = etag
                bytes_this_run += nbytes
                stats["bytes_done"] += nbytes
                spd = (bytes_this_run / 1024**2) / max(0.001, now - t_start)
                if now - last_hb >= 25.0 or len(etags) == total_parts:
                    last_hb = now
                    should_report = True

            if should_report:
                pct = 100.0 * len(etags) / total_parts
                log(f"PROGRESS {rel_path}: {len(etags)}/{total_parts} ({pct:.1f}%) speed={spd:.2f} MiB/s")
                oss_put_json(lkey, {
                    "worker_id": WORKER_ID,
                    "dst_rel": dst_rel,
                    "size": total_size,
                    "upload_id": upload_id,
                    "done_parts": len(etags),
                    "total_parts": total_parts,
                    "speed_mib_s": round(spd, 2),
                    "status": "running",
                    "updated_at": now,
                })
                oss_put_json(worker_hb_key(), {
                    "worker_id": WORKER_ID,
                    "current_file": dst_rel,
                    "done_parts": len(etags),
                    "total_parts": total_parts,
                    "file_pct": round(pct, 2),
                    "speed_mib_s": round(spd, 2),
                    "session_gib": round(stats["bytes_done"] / 1024**3, 3),
                    "files_done": stats["files_done"],
                    "global_obs_done": stats["global_obs_done"],
                    "global_obs_total": stats["global_obs_total"],
                    "updated_at": now,
                })

    if graceful_stop and len(etags) < total_parts:
        log(f"PAUSE {rel_path} at {len(etags)}/{total_parts} parts for next runner resume")
        oss_put_json(lkey, {
            "worker_id": WORKER_ID,
            "dst_rel": dst_rel,
            "size": total_size,
            "upload_id": upload_id,
            "done_parts": len(etags),
            "total_parts": total_parts,
            "status": "paused",
            "updated_at": 0,  # immediately claimable by next runner!
        })
        return False

    oss_complete_multipart(target_key, upload_id, etags)
    verified = oss_head_size(target_key)
    if verified != total_size:
        raise RuntimeError(f"Size mismatch on {rel_path}: {verified} != {total_size}")

    oss_put_json(lkey, {
        "worker_id": WORKER_ID,
        "dst_rel": dst_rel,
        "size": total_size,
        "upload_id": upload_id,
        "done_parts": total_parts,
        "total_parts": total_parts,
        "status": "done",
        "updated_at": time.time(),
    })
    stats["files_done"] += 1
    log(f"DONE {rel_path} ({total_size/1024**3:.2f} GiB)")
    return True


def load_missing_tasks(stats: dict) -> list[dict]:
    raw = oss_get_bytes(MANIFEST_KEY)
    assert raw is not None
    rows = [json.loads(line) for line in raw.decode("utf-8").splitlines() if line.strip()]
    obs_rows = [r for r in rows if r.get("rel_path", "").startswith("observations/")]
    param_rows = [r for r in rows if r.get("rel_path", "").startswith("parameters/")]

    existing_obs = oss_list_prefix(f"{OSS_PREFIX}/{OBS_SUBDIR}")
    obs_done = 0
    missing_obs = []
    for r in obs_rows:
        if existing_obs.get(f"{OSS_PREFIX}/{r['dst_rel']}") == int(r["size"]):
            obs_done += 1
        else:
            missing_obs.append(r)

    stats["global_obs_done"] = obs_done
    stats["global_obs_total"] = len(obs_rows)
    log(f"SCAN observations: {obs_done}/{len(obs_rows)} on OSS, {len(missing_obs)} missing")

    if missing_obs:
        random.Random(WORKER_ID).shuffle(missing_obs)
        return missing_obs

    existing_params = oss_list_prefix(f"{OSS_PREFIX}/{PARAM_SUBDIR}")
    missing_params = [r for r in param_rows if existing_params.get(f"{OSS_PREFIX}/{r['dst_rel']}") != int(r["size"])]
    log(f"SCAN parameters: {len(param_rows)-len(missing_params)}/{len(param_rows)} on OSS, {len(missing_params)} missing")
    random.Random(WORKER_ID).shuffle(missing_params)
    return missing_params


def main() -> None:
    req = [OSS_BUCKET, OSS_ENDPOINT, OSS_PREFIX, OSS_AK, OSS_SK, HF_TOKEN, MANIFEST_KEY]
    if not all(req):
        sys.exit("Missing required OSS_* / HF_TOKEN / MANIFEST_KEY environment variables")

    stats = {"files_done": 0, "bytes_done": 0, "global_obs_done": 0, "global_obs_total": 0}
    while time_left() > 180:
        try:
            tasks = load_missing_tasks(stats)
            if not tasks:
                log("ALL TARGET FILES VERIFIED ON OSS! Exiting cleanly.")
                return
            claimed = False
            for row in tasks:
                if time_left() <= 180:
                    break
                ok, prev_uid = try_claim_task(row)
                if not ok:
                    continue
                claimed = True
                completed = transfer_file(row, prev_uid, stats)
                if not completed:
                    return
                break
            if not claimed:
                log("No unclaimed tasks right now; sleeping 45s.")
                time.sleep(45)
        except Exception as e:
            log(f"WARN loop error: {type(e).__name__}: {e}")
            time.sleep(15)
    log(f"Reached MAX_RUNTIME_SEC ({MAX_RUNTIME_SEC}s), exiting cleanly after {stats['bytes_done']/1024**3:.2f} GiB.")


if __name__ == "__main__":
    main()
