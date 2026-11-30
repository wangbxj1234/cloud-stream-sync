#!/usr/bin/env python3
"""Zero-disk Hugging Face -> Aliyun OSS distributed streaming engine (v2: Full Queue).

All bucket, prefix, queue config, and credential settings are injected via environment variables.
Supports:
- Priority P0: AgiBotWorld-Beta proprio_stats/*.tar (joint actions)
- Dual-track scheduling:
  * `w*` workers prioritize AgiBotWorld-Beta observations/*.tar & parameters/*.tar, then remaining HF queue jobs.
  * `q*` workers prioritize proprio_stats/*.tar, then all 14 remaining HF queue jobs (KRVLA, RDT, TRex, ActionNet,
    LeRobot_v3, YAM, FineART, RH20T, LET-Base, OXE_67, AgiBot2026_extra, RoboCOIN_820, ABC-130k), then assist observations.
- Large files (>64 MiB): file-level optimistic lock + 16 MiB Range -> OSS Multipart Upload with cross-worker resume.
- Small/medium files (<=64 MiB): 200-file batch locks + 20-thread keep-alive PUT pipeline (zero lock overhead).
- Strict pruning of simulation & hidden build dirs (.git, .cache, .dataset_build, .denseprompt_merge, exclude_prefixes).
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import http.client
import json
import os
import random
import re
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
QUEUE_JSON_KEY = os.environ.get("QUEUE_JSON_KEY", "").strip()

PART_SIZE = int(os.environ.get("PART_MB", "16")) * 1024 * 1024
LARGE_THRESHOLD = 64 * 1024 * 1024
SMALL_BATCH_SIZE = 200
CONCURRENCY = int(os.environ.get("CONCURRENCY", "12"))
SMALL_CONCURRENCY = int(os.environ.get("SMALL_CONCURRENCY", "20"))
LOCK_TTL_SEC = int(os.environ.get("LOCK_TTL_SEC", "360"))
MAX_RUNTIME_SEC = int(os.environ.get("MAX_RUNTIME_SEC", "19800"))

WORKER_ID = os.environ.get("WORKER_ID", f"{socket.gethostname()}-{random.randint(1000, 9999)}")
WORKER_TRACK = os.environ.get("WORKER_TRACK", "queue" if "-q" in WORKER_ID else "agibot").strip()
BOOT_TS = time.time()

SSL_CTX = ssl.create_default_context(cafile=CA_FILE) if CA_FILE else ssl.create_default_context()
_TLS_LOCAL = threading.local()

SKIP_DIR_NAMES = {".git", ".cache", ".dataset_build", ".denseprompt_merge", "__pycache__"}
SKIP_COMPLETED_JOBS = {"02a_AgiBotWorld2026_ms", "07a_RoboMIND2.0_ms", "07b_RoboMIND1.0_ms", "09_Galaxea"}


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


def oss_put_bytes(key: str, raw: bytes, content_type: str = "application/octet-stream") -> None:
    qkey = "/" + urllib.parse.quote(key, safe="/")
    oss_call("PUT", qkey, f"/{OSS_BUCKET}/{key}", body=raw, content_type=content_type, timeout=90.0)


def oss_put_json(key: str, obj: dict) -> None:
    oss_put_bytes(key, json.dumps(obj, ensure_ascii=False).encode("utf-8"), "application/json")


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
        qrev = urllib.parse.quote(self.revision, safe="")
        qpath = urllib.parse.quote(self.rel_path, safe="/")
        path = f"/datasets/{self.repo_id}/resolve/{qrev}/{qpath}"
        cur_host = "huggingface.co"
        cur_path = path
        for _ in range(5):
            conn = http.client.HTTPSConnection(cur_host, timeout=30.0, context=SSL_CTX)
            try:
                hdrs = {"User-Agent": "stream-sync/2.0", "Range": "bytes=0-0"}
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
                raise RuntimeError(f"HF resolve HTTP {resp.status} for {self.repo_id}/{self.rel_path}")
            finally:
                conn.close()
        raise RuntimeError("Too many redirects")


def fetch_hf_full(repo_id: str, revision: str, rel_path: str, expect_size: int) -> bytes:
    if expect_size == 0:
        return b""
    uc = SignedUrlCache(repo_id, revision, rel_path)
    return fetch_hf_range(uc, 0, expect_size - 1)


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
            hdrs = {"Range": f"bytes={start}-{end}", "User-Agent": "stream-sync/2.0"}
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


def _should_skip_path(rel_path: str, is_dir: bool, inc: list[str], exc: list[str]) -> bool:
    norm = rel_path.strip("/") + ("/" if is_dir else "")
    parts = rel_path.strip("/").split("/")
    if any(p in SKIP_DIR_NAMES for p in parts):
        return True
    for ex in exc:
        ex_norm = ex.lstrip("/")
        if norm.startswith(ex_norm) or rel_path.lstrip("/").startswith(ex_norm.rstrip("/") + "/"):
            return True
    if inc:
        if is_dir:
            # Traverse directory if it is inside an included prefix OR is an ancestor of an included prefix
            ok = any(norm.startswith(ip.lstrip("/")) or ip.lstrip("/").startswith(norm) for ip in inc)
            if not ok:
                return True
        else:
            if not any(norm.startswith(ip.lstrip("/")) for ip in inc):
                return True
    return False


def hf_tree_page(path_and_query: str, touch=None) -> tuple[list[dict], str | None]:
    hard = 0
    limited = 0
    while True:
        if touch:
            touch()
        conn = http.client.HTTPSConnection("huggingface.co", timeout=30.0, context=SSL_CTX)
        try:
            hdrs = {"User-Agent": "stream-sync/2.0"}
            if HF_TOKEN:
                hdrs["Authorization"] = f"Bearer {HF_TOKEN}"
            conn.request("GET", path_and_query, headers=hdrs)
            resp = conn.getresponse()
            body = resp.read()
            if resp.status == 404:
                return [], None
            if resp.status == 429:
                limited += 1
                if limited >= 20:
                    raise RuntimeError(f"HF tree HTTP 429: {body[:160]!r}")
                time.sleep(15)
                continue
            if resp.status != 200:
                raise RuntimeError(f"HF tree HTTP {resp.status}: {body[:160]!r}")
            link = resp.getheader("Link") or ""
            next_pq = None
            m = re.search(r'<(?:https://huggingface\.co)?(/api/[^>]+)>;\s*rel="next"', link)
            if m:
                next_pq = m.group(1)
            return json.loads(body.decode("utf-8")), next_pq
        except RuntimeError:
            raise
        except Exception:
            hard += 1
            if hard >= 5:
                raise
            time.sleep(1.5 * hard)
        finally:
            conn.close()


def get_or_build_repo_manifest(
    repo_id: str,
    revision: str,
    dst_subdir: str,
    inc: list[str],
    exc: list[str],
) -> list[dict]:
    sig_str = json.dumps([repo_id, revision, dst_subdir, inc, exc], sort_keys=True)
    cache_id = hashlib.sha1(sig_str.encode("utf-8")).hexdigest()[:20]
    cache_key = f"{OSS_PREFIX}/_pipeline/cloud_relay/repo_manifests/{cache_id}.jsonl"

    def parse(raw: bytes) -> list[dict]:
        return [json.loads(ln) for ln in raw.decode("utf-8").splitlines() if ln.strip()]

    cached = oss_get_bytes(cache_key, allow_404=True)
    if cached is not None:
        return parse(cached)

    lock_name = f"manifest:{cache_id}"
    ok, _prev = try_claim_lock(lock_name)
    if not ok:
        raise RuntimeError(f"manifest build busy {repo_id}")
    cached = oss_get_bytes(cache_key, allow_404=True)
    if cached is not None:
        return parse(cached)

    def touch() -> None:
        oss_put_json(lock_key_for(lock_name), {
            "worker_id": WORKER_ID,
            "lock_name": lock_name,
            "status": "running",
            "updated_at": time.time(),
        })

    log(f"Recursive listing HF tree {repo_id}@{revision} -> {dst_subdir}")
    qrev = urllib.parse.quote(revision, safe="")
    pq: str | None = f"/api/datasets/{repo_id}/tree/{qrev}?recursive=1&limit=1000"
    files: list[dict] = []
    pages = 0
    while pq:
        entries, pq = hf_tree_page(pq, touch=touch)
        pages += 1
        for ent in entries:
            etype = ent.get("type")
            epath = ent.get("path", "")
            if etype != "file" or not epath or epath in (".gitattributes",):
                continue
            if _should_skip_path(epath, False, inc, exc):
                continue
            lfs = ent.get("lfs")
            sz = int(lfs["size"]) if isinstance(lfs, dict) and "size" in lfs else int(ent.get("size") or 0)
            files.append({
                "repo_id": repo_id,
                "revision": revision,
                "rel_path": epath,
                "dst_rel": f"{dst_subdir.strip('/')}/{epath}",
                "size": sz,
            })
        if pages % 20 == 0:
            log(f"Listing {repo_id}: {pages} pages, {len(files)} files")

    if not files:
        raise RuntimeError(f"empty tree {repo_id}@{revision}")

    files.sort(key=lambda r: r["rel_path"])
    raw_jsonl = "\n".join(json.dumps(r, ensure_ascii=False) for r in files).encode("utf-8")
    oss_put_bytes(cache_key, raw_jsonl, "application/x-ndjson")
    log(f"Cached manifest {repo_id}: {len(files)} files ({sum(r['size'] for r in files)/1024**3:.2f} GiB)")
    return files


def lock_key_for(lock_name: str) -> str:
    h = hashlib.sha1(lock_name.encode("utf-8")).hexdigest()[:22]
    return f"{OSS_PREFIX}/_pipeline/cloud_relay/locks/{h}.json"


def worker_hb_key() -> str:
    return f"{OSS_PREFIX}/_pipeline/cloud_relay/workers/{WORKER_ID}.json"


def report_worker_hb(stats: dict, current_label: str, pct: float, spd: float) -> None:
    try:
        oss_put_json(worker_hb_key(), {
            "worker_id": WORKER_ID,
            "track": WORKER_TRACK,
            "current_job": stats.get("current_job", ""),
            "current_file": current_label,
            "done_parts": stats.get("cur_done", 0),
            "total_parts": stats.get("cur_total", 0),
            "file_pct": round(pct, 2),
            "speed_mib_s": round(spd, 2),
            "session_gib": round(stats["bytes_done"] / 1024**3, 3),
            "files_done": stats["files_done"],
            "global_obs_done": stats.get("global_obs_done", 0),
            "global_obs_total": stats.get("global_obs_total", 1139),
            "updated_at": time.time(),
        })
    except Exception:
        pass


def try_claim_lock(lock_name: str, check_done_fn=None) -> tuple[bool, dict]:
    if check_done_fn and check_done_fn():
        return False, {}
    lkey = lock_key_for(lock_name)
    raw = oss_get_bytes(lkey, allow_404=True)
    now = time.time()
    prev_info: dict = {}
    if raw:
        try:
            prev_info = json.loads(raw.decode("utf-8"))
            if prev_info.get("status") == "done":
                if check_done_fn is None or check_done_fn():
                    return False, prev_info
            age = now - float(prev_info.get("updated_at", 0))
            if prev_info.get("status") == "running" and prev_info.get("worker_id") != WORKER_ID and age < LOCK_TTL_SEC:
                return False, prev_info
        except Exception:
            prev_info = {}

    claim = {
        "worker_id": WORKER_ID,
        "lock_name": lock_name,
        "upload_id": prev_info.get("upload_id"),
        "status": "running",
        "updated_at": now,
    }
    oss_put_json(lkey, claim)
    time.sleep(1.5 + random.random() * 0.7)
    verify_raw = oss_get_bytes(lkey, allow_404=True)
    if not verify_raw:
        return False, prev_info
    if json.loads(verify_raw.decode("utf-8")).get("worker_id") != WORKER_ID:
        return False, prev_info
    return True, prev_info


def transfer_large_file(row: dict, prev_uid: str | None, stats: dict) -> bool:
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
        oss_put_bytes(target_key, data)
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
    log(f"START {dst_rel} ({total_size/1024**3:.2f} GiB) resumed={len(etags)}/{total_parts} todo={len(todo_parts)}")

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
                stats["cur_done"] = len(etags)
                stats["cur_total"] = total_parts
                spd = (bytes_this_run / 1024**2) / max(0.001, now - t_start)
                if now - last_hb >= 25.0 or len(etags) == total_parts:
                    last_hb = now
                    should_report = True

            if should_report:
                pct = 100.0 * len(etags) / total_parts
                log(f"PROGRESS {dst_rel}: {len(etags)}/{total_parts} ({pct:.1f}%) speed={spd:.2f} MiB/s")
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
                report_worker_hb(stats, dst_rel, pct, spd)

    if graceful_stop and len(etags) < total_parts:
        log(f"PAUSE {dst_rel} at {len(etags)}/{total_parts} parts")
        oss_put_json(lkey, {
            "worker_id": WORKER_ID,
            "dst_rel": dst_rel,
            "size": total_size,
            "upload_id": upload_id,
            "done_parts": len(etags),
            "total_parts": total_parts,
            "status": "paused",
            "updated_at": 0,
        })
        return False

    oss_complete_multipart(target_key, upload_id, etags)
    verified = oss_head_size(target_key)
    if verified != total_size:
        raise RuntimeError(f"Size mismatch on {dst_rel}: {verified} != {total_size}")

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
    log(f"DONE {dst_rel} ({total_size/1024**3:.2f} GiB)")
    return True


def transfer_small_batch(lock_name: str, batch_rows: list[dict], stats: dict) -> bool:
    lkey = lock_key_for(lock_name)
    total = len(batch_rows)
    done_cnt = 0
    bytes_run = 0
    t_start = time.time()
    last_hb = time.time()
    mu = threading.Lock()
    graceful_stop = False

    log(f"BATCH START {lock_name}: {total} small files ({sum(int(r['size']) for r in batch_rows)/1024**2:.1f} MiB)")

    def do_one(r: dict) -> int:
        sz = int(r["size"])
        tkey = f"{OSS_PREFIX}/{r['dst_rel']}"
        if sz <= PART_SIZE:
            raw = fetch_hf_full(r["repo_id"], r.get("revision", "main"), r["rel_path"], sz)
            oss_put_bytes(tkey, raw)
            return sz
        # Medium file (16 MiB < sz <= 64 MiB): 4-part multipart
        uc = SignedUrlCache(r["repo_id"], r.get("revision", "main"), r["rel_path"])
        uid = oss_init_multipart(tkey)
        qkey = "/" + urllib.parse.quote(tkey, safe="/")
        etags = {}
        nparts = (sz + PART_SIZE - 1) // PART_SIZE
        for pnum in range(1, nparts + 1):
            st = (pnum - 1) * PART_SIZE
            ed = min(sz, st + PART_SIZE) - 1
            chunk = fetch_hf_range(uc, st, ed)
            http_p = f"{qkey}?partNumber={pnum}&uploadId={urllib.parse.quote(uid)}"
            can_r = f"/{OSS_BUCKET}/{tkey}?partNumber={pnum}&uploadId={uid}"
            _, hdrs, _ = oss_call("PUT", http_p, can_r, body=chunk, content_type="application/octet-stream", timeout=120.0)
            etags[pnum] = hdrs["etag"].strip()
        oss_complete_multipart(tkey, uid, etags)
        return sz

    with ThreadPoolExecutor(max_workers=SMALL_CONCURRENCY) as pool:
        it = iter(batch_rows)
        inflight = {}
        for _ in range(min(SMALL_CONCURRENCY * 2, total)):
            r = next(it, None)
            if r is not None:
                inflight[pool.submit(do_one, r)] = r

        while inflight:
            fut = next(as_completed(inflight))
            cur_r = inflight.pop(fut)
            if time_left() > 90:
                nxt = next(it, None)
                if nxt is not None:
                    inflight[pool.submit(do_one, nxt)] = nxt
            else:
                graceful_stop = True

            sz = fut.result()
            now = time.time()
            should_hb = False
            with mu:
                done_cnt += 1
                bytes_run += sz
                stats["files_done"] += 1
                stats["bytes_done"] += sz
                stats["cur_done"] = done_cnt
                stats["cur_total"] = total
                spd = (bytes_run / 1024**2) / max(0.001, now - t_start)
                if now - last_hb >= 20.0 or done_cnt == total:
                    last_hb = now
                    should_hb = True

            if should_hb:
                pct = 100.0 * done_cnt / total
                log(f"BATCH PROGRESS {lock_name}: {done_cnt}/{total} ({pct:.1f}%) speed={spd:.2f} MiB/s")
                oss_put_json(lkey, {"worker_id": WORKER_ID, "lock_name": lock_name, "status": "running", "updated_at": now})
                report_worker_hb(stats, f"{cur_r['dst_rel']} [batch {done_cnt}/{total}]", pct, spd)

    if graceful_stop and done_cnt < total:
        oss_put_json(lkey, {"worker_id": WORKER_ID, "lock_name": lock_name, "status": "paused", "updated_at": 0})
        return False

    oss_put_json(lkey, {"worker_id": WORKER_ID, "lock_name": lock_name, "status": "done", "updated_at": time.time()})
    log(f"BATCH DONE {lock_name}: {total} files")
    return True


def run_agibot_section(rows: list[dict], prefix_sub: str, label: str, stats: dict) -> str:
    """Returns 'worked' (did 1 unit), 'clean' (0 missing), or 'busy' (all claimed by peers), or 'stop'."""
    if not rows:
        return "clean"
    existing = oss_list_prefix(f"{OSS_PREFIX}/AgiBotWorld-Beta/{prefix_sub}")
    done_n = 0
    missing = []
    for r in rows:
        if existing.get(f"{OSS_PREFIX}/{r['dst_rel']}") == int(r["size"]):
            done_n += 1
        else:
            missing.append(r)

    if prefix_sub == "observations/":
        stats["global_obs_done"] = done_n
        stats["global_obs_total"] = len(rows)

    log(f"SCAN AgiBot {label}: {done_n}/{len(rows)} on OSS, {len(missing)} missing")
    if not missing:
        return "clean"

    stats["current_job"] = f"AgiBot-{label}"
    order = list(missing)
    random.Random(WORKER_ID).shuffle(order)
    for row in order:
        if time_left() <= 180:
            return "stop"
        tkey = f"{OSS_PREFIX}/{row['dst_rel']}"
        expect = int(row["size"])
        ok, prev = try_claim_lock(row["dst_rel"], check_done_fn=lambda tk=tkey, ex=expect: oss_head_size(tk) == ex)
        if not ok:
            continue
        if not transfer_large_file(row, prev.get("upload_id"), stats):
            return "stop"
        return "worked"
    return "busy"


def run_queue_jobs_pass(queue_jobs: list[dict], stats: dict) -> str:
    rng = random.Random(WORKER_ID)
    any_busy = False
    for job in queue_jobs:
        jid = job.get("job_id", "")
        if jid in SKIP_COMPLETED_JOBS or jid.startswith("02b_"):
            continue
        if job.get("source") != "hf":
            continue
        inc = job.get("include_prefixes") or []
        exc = job.get("exclude_prefixes") or []
        repos = list(job.get("repos") or [])
        if len(repos) > 4:
            # Spread workers across multi-repo jobs (OXE 67, RoboCOIN 820, RH20T 9)
            rng.shuffle(repos)

        for rp in repos:
            if time_left() <= 180:
                return "stop"
            repo_id = rp["repo_id"]
            revision = rp.get("revision", "main")
            dst_subdir = rp["dst_subdir"].strip("/")

            # Fast skip flag if repo was already verified 100% complete on OSS!
            done_flag_key = f"{OSS_PREFIX}/_pipeline/cloud_relay/repo_done/{hashlib.sha1((jid + ':' + dst_subdir).encode()).hexdigest()[:20]}.json"
            if oss_get_bytes(done_flag_key, allow_404=True) is not None:
                continue

            try:
                all_files = get_or_build_repo_manifest(repo_id, revision, dst_subdir, inc, exc)
            except Exception as repo_err:
                log(f"WARN skip repo {repo_id}@{revision} ({jid}): {repo_err}")
                continue
            if not all_files:
                oss_put_json(done_flag_key, {"job_id": jid, "dst_subdir": dst_subdir, "files": 0, "done_at": time.time()})
                continue

            existing = oss_list_prefix(f"{OSS_PREFIX}/{dst_subdir}/")
            missing = [r for r in all_files if existing.get(f"{OSS_PREFIX}/{r['dst_rel']}") != int(r["size"])]
            if not missing:
                log(f"REPO VERIFIED COMPLETE {jid} -> {dst_subdir} ({len(all_files)} files)")
                oss_put_json(done_flag_key, {"job_id": jid, "dst_subdir": dst_subdir, "files": len(all_files), "done_at": time.time()})
                continue

            stats["current_job"] = jid
            large_missing = [r for r in missing if int(r["size"]) > LARGE_THRESHOLD]
            small_missing = [r for r in missing if int(r["size"]) <= LARGE_THRESHOLD]
            log(f"JOB {jid} [{dst_subdir}]: {len(all_files)-len(missing)}/{len(all_files)} done, missing large={len(large_missing)} small={len(small_missing)}")

            # 1) Try small batches first (fast metadata + episodes)
            if small_missing:
                batches = [
                    (idx, small_missing[i : i + SMALL_BATCH_SIZE])
                    for idx, i in enumerate(range(0, len(small_missing), SMALL_BATCH_SIZE))
                ]
                rng.shuffle(batches)
                for b_idx, b_rows in batches:
                    if time_left() <= 180:
                        return "stop"
                    lname = f"batch:{jid}:{dst_subdir}:{b_idx}:{b_rows[0]['rel_path']}"
                    ok, _ = try_claim_lock(lname)
                    if not ok:
                        any_busy = True
                        continue
                    if not transfer_small_batch(lname, b_rows, stats):
                        return "stop"
                    return "worked"

            # 2) Try large files
            if large_missing:
                rng.shuffle(large_missing)
                for row in large_missing:
                    if time_left() <= 180:
                        return "stop"
                    tkey = f"{OSS_PREFIX}/{row['dst_rel']}"
                    expect = int(row["size"])
                    ok, prev = try_claim_lock(row["dst_rel"], check_done_fn=lambda tk=tkey, ex=expect: oss_head_size(tk) == ex)
                    if not ok:
                        any_busy = True
                        continue
                    if not transfer_large_file(row, prev.get("upload_id"), stats):
                        return "stop"
                    return "worked"

    return "busy" if any_busy else "clean"


def main() -> None:
    req = [OSS_BUCKET, OSS_ENDPOINT, OSS_PREFIX, OSS_AK, OSS_SK, HF_TOKEN, MANIFEST_KEY]
    if not all(req):
        sys.exit("Missing required OSS_* / HF_TOKEN / MANIFEST_KEY environment variables")

    raw_mf = oss_get_bytes(MANIFEST_KEY)
    assert raw_mf is not None
    agibot_rows = [json.loads(ln) for ln in raw_mf.decode("utf-8").splitlines() if ln.strip()]
    prop_rows = [r for r in agibot_rows if r.get("rel_path", "").startswith("proprio_stats/")]
    obs_rows = [r for r in agibot_rows if r.get("rel_path", "").startswith("observations/")]
    param_rows = [r for r in agibot_rows if r.get("rel_path", "").startswith("parameters/")]

    queue_jobs: list[dict] = []
    qkey = QUEUE_JSON_KEY or f"{OSS_PREFIX}/_pipeline/cloud_relay/queue_jobs_v2.json"
    raw_q = oss_get_bytes(qkey, allow_404=True)
    if raw_q:
        queue_jobs = json.loads(raw_q.decode("utf-8"))
        queue_jobs.sort(key=lambda j: int(j.get("queue_priority", 99)))
        log(f"Loaded {len(queue_jobs)} jobs from {qkey} (track={WORKER_TRACK})")

    stats = {"files_done": 0, "bytes_done": 0, "global_obs_done": 0, "global_obs_total": len(obs_rows)}

    while time_left() > 180:
        try:
            # P0 for ALL workers: finish AgiBot joint packs (proprio_stats/*.tar) immediately!
            st_p0 = run_agibot_section(prop_rows, "proprio_stats/", "proprio_stats", stats)
            if st_p0 == "stop":
                break
            if st_p0 == "worked":
                continue

            if WORKER_TRACK == "queue" and queue_jobs:
                # Track Q: clear all 14 remaining HF datasets first, then help AgiBot observations & parameters!
                st_q = run_queue_jobs_pass(queue_jobs, stats)
                if st_q == "stop":
                    break
                if st_q == "worked":
                    continue
                st_obs = run_agibot_section(obs_rows, "observations/", "observations", stats)
                if st_obs in ("stop", "worked"):
                    if st_obs == "stop":
                        break
                    continue
                st_par = run_agibot_section(param_rows, "parameters/", "parameters", stats)
                if st_par == "stop":
                    break
                if st_par == "worked":
                    continue
            else:
                # Track W: clear AgiBot observations -> parameters -> remaining HF datasets!
                st_obs = run_agibot_section(obs_rows, "observations/", "observations", stats)
                if st_obs == "stop":
                    break
                if st_obs == "worked":
                    continue
                st_par = run_agibot_section(param_rows, "parameters/", "parameters", stats)
                if st_par == "stop":
                    break
                if st_par == "worked":
                    continue
                if queue_jobs:
                    st_q = run_queue_jobs_pass(queue_jobs, stats)
                    if st_q == "stop":
                        break
                    if st_q == "worked":
                        continue

            if st_p0 == "clean" and (not queue_jobs or st_q == "clean") and st_obs == "clean" and st_par == "clean":
                log("ALL AGIBOT & HF QUEUE DATASETS VERIFIED ON OSS! Exiting cleanly.")
                report_worker_hb(stats, "ALL_DONE", 100.0, 0.0)
                return

            log("All remaining items currently claimed by active peers; sleeping 45s.")
            time.sleep(45)
        except Exception as e:
            log(f"WARN loop error: {type(e).__name__}: {e}")
            time.sleep(15)

    log(f"Reached MAX_RUNTIME_SEC, exiting cleanly after {stats['bytes_done']/1024**3:.2f} GiB.")


if __name__ == "__main__":
    main()
