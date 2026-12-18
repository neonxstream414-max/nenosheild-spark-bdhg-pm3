#!/usr/bin/env python3
"""
MHBD Cloud Transcoder Worker - Runs inside GitHub Actions Runner.
Uses MHBCloud Resolver (R2 / CFWorker / GPMC) first to avoid Google Drive download quota,
with automatic authenticated Google Drive fallback, transcodes 720p/480p with ultrafast,
and uploads encoded fMP4 HLS streams cleanly to Drive.
"""
import os
import sys
import json
import time
import re
import math
import subprocess
import requests


def send_callback(callback_url, secret, payload):
    if not callback_url:
        return
    headers = {
        "Content-Type": "application/json",
        "X-Pipeline-Secret": secret,
        "Authorization": f"Bearer {secret}"
    }
    try:
        r = requests.post(callback_url, json=payload, headers=headers, timeout=15)
        print(f"[Callback] {payload.get('action')} -> HTTP {r.status_code}")
    except Exception as e:
        print(f"[Callback Warning] Failed to send callback: {e}")


def refresh_drive_token(client_id, client_secret, refresh_token):
    r = requests.post("https://oauth2.googleapis.com/token", data={
        "client_id": client_id,
        "client_secret": client_secret,
        "refresh_token": refresh_token,
        "grant_type": "refresh_token"
    }, timeout=20)
    r.raise_for_status()
    return r.json()["access_token"]


def download_file(url, target_path, headers=None):
    with requests.get(url, headers=headers, stream=True, timeout=60, allow_redirects=True) as r:
        r.raise_for_status()
        ct = (r.headers.get("content-type") or "").lower()
        if "text/html" in ct or "application/json" in ct or "application/xhtml" in ct:
            raise RuntimeError(f"Non-media Content-Type received: {ct}")
        total_size = int(r.headers.get("content-length") or 0)
        downloaded = 0
        t0 = time.time()
        last_log = t0
        first_chunk_checked = False
        with open(target_path, "wb") as f:
            for chunk in r.iter_content(chunk_size=4 * 1024 * 1024):
                if chunk:
                    if not first_chunk_checked:
                        head = chunk[:256].lstrip().lower()
                        if head.startswith((b"<!doctype", b"<html", b"{")):
                            raise RuntimeError("Downloaded payload looks like HTML/JSON error page, not video")
                        first_chunk_checked = True
                    f.write(chunk)
                    downloaded += len(chunk)
                    now = time.time()
                    if now - last_log > 3:
                        pct = (downloaded / total_size * 100) if total_size > 0 else 0
                        speed = (downloaded / max(now - t0, 0.1)) / (1024 * 1024)
                        print(f"   Downloading: {downloaded / (1024*1024):.1f} MB / {total_size / (1024*1024):.1f} MB ({pct:.1f}%) @ {speed:.1f} MB/s")
                        last_log = now
        if downloaded < 512 * 1024:
            raise RuntimeError(f"Downloaded file too small ({downloaded} bytes)")
        if total_size > 0 and downloaded < int(total_size * 0.995):
            raise RuntimeError(f"Incomplete download: {downloaded}/{total_size} bytes")


def resolve_mhb_candidates(mhb_backup_id, primary_resolver, api_key):
    candidates = []
    endpoints = []
    for base in (primary_resolver, "https://new.driveshare.top/api/v1/resolve", "https://mhbcloud.xyz/api/v1/resolve"):
        if base and base.strip() and base.strip() not in endpoints:
            endpoints.append(base.strip())

    for base in endpoints:
        try:
            r = requests.get(
                base,
                params={"api_key": api_key, "url": mhb_backup_id},
                timeout=12
            )
            if not r.ok:
                print(f"[MHBCloud] Resolver {base} returned HTTP {r.status_code}")
                continue
            data = r.json()
            if not isinstance(data, dict):
                continue
            links = data.get("links") or {}
            r2 = data.get("r2")
            r2_ready = not (isinstance(r2, dict) and r2.get("ready") is False)
            r2_url = (links.get("r2_link") or links.get("r2") or (r2.get("url") if isinstance(r2, dict) else "") or "") if r2_ready else ""
            for label, u in (
                ("mhbcloud:r2", r2_url),
                ("mhbcloud:cfworker", links.get("cfworker_link")),
                ("mhbcloud:gpmc", links.get("gpmc_link")),
            ):
                if isinstance(u, str) and u.strip().startswith(("http://", "https://")):
                    u = u.strip()
                    if all(existing_u != u for _, existing_u in candidates):
                        candidates.append((label, u))
            if candidates:
                print(f"[MHBCloud] Resolved {len(candidates)} candidate mirror(s) via {base}")
                break
        except Exception as e:
            print(f"[MHBCloud] Resolver error ({base}): {e}")
    return candidates


def probe_video_input(path):
    probe_cmd = [
        "ffprobe", "-v", "quiet", "-print_format", "json",
        "-show_streams", "-show_format", path
    ]
    probe_res = subprocess.run(probe_cmd, capture_output=True, text=True, check=True, timeout=60)
    probe_data = json.loads(probe_res.stdout)

    video_stream = None
    for st in probe_data.get("streams", []):
        if st.get("codec_type") != "video":
            continue
        disp = st.get("disposition") or {}
        cname = (st.get("codec_name") or "").lower()
        if disp.get("attached_pic") == 1 or cname in ("mjpeg", "png", "bmp", "webp"):
            continue
        video_stream = st
        break

    if not video_stream:
        raise RuntimeError("No valid main video stream found in downloaded file")

    duration_sec = float(probe_data.get("format", {}).get("duration") or 0)
    if duration_sec <= 0 and video_stream.get("duration"):
        duration_sec = float(video_stream.get("duration"))
    total_duration = max(duration_sec, 1.0)
    return video_stream, total_duration


def resolve_parent_folder(file_id, token):
    if not file_id or not token:
        return None
    try:
        r = requests.get(
            f"https://www.googleapis.com/drive/v3/files/{file_id}",
            params={"fields": "parents", "supportsAllDrives": "true"},
            headers={"Authorization": f"Bearer {token}"},
            timeout=15
        )
        if r.ok:
            parents = r.json().get("parents") or []
            if parents:
                return str(parents[0])
    except Exception as e:
        print(f"[Drive Folder Lookup Warning] {e}")
    return None


def get_drive_offset(upload_url, file_size):
    """Query Google Drive to find out how many bytes were safely received."""
    for attempt in range(5):
        try:
            r = requests.put(
                upload_url,
                headers={"Content-Range": f"bytes */{file_size}"},
                timeout=30
            )
            if r.status_code in (200, 201):
                return file_size, r.json()
            if r.status_code == 308:
                range_header = r.headers.get("Range")
                if range_header:
                    last_byte = int(range_header.split("-")[1])
                    return last_byte + 1, None
                return 0, None
        except Exception as e:
            print(f"      [Status Query Attempt {attempt+1}] Error querying upload status: {e}")
            time.sleep(2 * (attempt + 1))
    return 0, None


def upload_to_drive(file_path, folder_id, access_token, mime_type="application/octet-stream"):
    file_name = os.path.basename(file_path)
    file_size = os.path.getsize(file_path)
    print(f"[Drive Upload] Uploading {file_name} ({file_size / (1024*1024):.2f} MB)...")

    meta = {
        "name": file_name,
        "parents": [folder_id] if folder_id else []
    }
    headers = {
        "Authorization": f"Bearer {access_token}",
        "Content-Type": "application/json; charset=UTF-8",
        "X-Upload-Content-Type": mime_type,
        "X-Upload-Content-Length": str(file_size)
    }

    upload_url = None
    last_init_err = ""
    for init_try in range(5):
        try:
            init_res = requests.post(
                "https://www.googleapis.com/upload/drive/v3/files?uploadType=resumable",
                headers=headers,
                json=meta,
                timeout=45
            )
            if not init_res.ok:
                err_body = (init_res.text or "").replace("\n", " ").strip()[:280]
                last_init_err = f"HTTP {init_res.status_code}: {err_body}"
                if init_res.status_code == 403 and ("userRateLimitExceeded" in err_body or "storageQuotaExceeded" in err_body or "dailyLimitExceeded" in err_body):
                    raise RuntimeError(f"Drive upload quota error {last_init_err}")
                init_res.raise_for_status()
            upload_url = init_res.headers.get("Location")
            if upload_url:
                break
        except RuntimeError:
            raise
        except Exception as e:
            last_init_err = str(e)
            print(f"[Drive Upload] Init try {init_try+1} failed: {e}. Retrying in 3s...")
            time.sleep(3)

    if not upload_url:
        raise RuntimeError(f"Could not initiate Google Drive resumable upload session for {file_name}: {last_init_err}")

    chunk_size = 32 * 1024 * 1024
    with open(file_path, "rb") as f:
        offset = 0
        last_log_time = time.time()
        while offset < file_size:
            f.seek(offset)
            chunk = f.read(chunk_size)
            chunk_len = len(chunk)
            up_headers = {
                "Content-Length": str(chunk_len),
                "Content-Range": f"bytes {offset}-{offset + chunk_len - 1}/{file_size}"
            }

            chunk_success = False
            for retry in range(7):
                try:
                    r = requests.put(upload_url, headers=up_headers, data=chunk, timeout=180)
                    if r.status_code in (200, 201):
                        res_data = r.json()
                        print(f"[Drive Upload] Done: {file_name} -> ID: {res_data.get('id')}")
                        return res_data.get("id"), file_size
                    elif r.status_code == 308:
                        offset += chunk_len
                        chunk_success = True
                        now = time.time()
                        if now - last_log_time > 10 or offset >= file_size:
                            pct = (offset / file_size) * 100
                            print(f"   [Drive Upload] {offset / (1024*1024):.1f} MB / {file_size / (1024*1024):.1f} MB ({pct:.1f}%)")
                            last_log_time = now
                        break
                    elif r.status_code in (500, 502, 503, 504, 408):
                        print(f"   [Drive Upload] Server returned HTTP {r.status_code}, checking status in {2*(retry+1)}s...")
                        time.sleep(2 * (retry + 1))
                        server_offset, final_data = get_drive_offset(upload_url, file_size)
                        if final_data and (final_data.get("id")):
                            print(f"[Drive Upload] Done (recovered): {file_name} -> ID: {final_data.get('id')}")
                            return final_data.get("id"), file_size
                        if server_offset > offset:
                            offset = server_offset
                            chunk_success = True
                            break
                    else:
                        err_b = (r.text or "").replace("\n", " ").strip()[:240]
                        if r.status_code == 403 and ("userRateLimitExceeded" in err_b or "storageQuotaExceeded" in err_b or "dailyLimitExceeded" in err_b):
                            raise RuntimeError(f"Drive upload quota error HTTP 403: {err_b}")
                        print(f"   [Drive Upload] Unexpected HTTP {r.status_code}: {err_b}")
                        time.sleep(3)
                except RuntimeError:
                    raise
                except Exception as err:
                    print(f"   [Drive Upload] Network/SSL error at byte {offset} ({err}), retry {retry+1}/7...")
                    time.sleep(3 * (retry + 1))
                    server_offset, final_data = get_drive_offset(upload_url, file_size)
                    if final_data and final_data.get("id"):
                        print(f"[Drive Upload] Done (recovered after SSL drop): {file_name} -> ID: {final_data.get('id')}")
                        return final_data.get("id"), file_size
                    if server_offset > offset:
                        offset = server_offset
                        chunk_success = True
                        break

            if not chunk_success and offset < file_size:
                server_offset, final_data = get_drive_offset(upload_url, file_size)
                if final_data and final_data.get("id"):
                    return final_data.get("id"), file_size
                if server_offset > offset:
                    offset = server_offset
                    continue
                raise RuntimeError(f"Upload failed for {file_name} at byte offset {offset} after multiple retries")

    raise RuntimeError(f"Upload loop exited without completion for {file_name}")


def main():
    raw_payload = os.environ.get("EVENT_PAYLOAD", "{}")
    print(f"Payload received: {raw_payload[:200]}...")
    try:
        payload = json.loads(raw_payload) if isinstance(raw_payload, str) else raw_payload
    except Exception as e:
        print(f"Error parsing EVENT_PAYLOAD: {e}")
        sys.exit(1)

    video_id = payload.get("video_id") or payload.get("videoId")
    targets = payload.get("targets") or ["720p"]
    callback_url = payload.get("callback_url") or payload.get("callbackUrl")
    secret = payload.get("secret") or payload.get("pipeline_secret") or ""
    worker_id = payload.get("worker_id")
    worker_name = payload.get("worker_name") or "GitHub Cloud Worker"
    worker_repo = payload.get("worker_repo") or os.environ.get("GITHUB_REPOSITORY", "")

    drive_config = payload.get("drive_config") or {}
    client_id = drive_config.get("client_id")
    client_secret = drive_config.get("client_secret")
    refresh_token = drive_config.get("refresh_token")
    folder_id = drive_config.get("folder_id")
    master_file_id = drive_config.get("master_file_id") or payload.get("gdrive_file_id") or payload.get("gdriveFileId")
    drive_account_id = drive_config.get("drive_account_id")

    up_cfg = payload.get("upload_drive_config") or {}
    up_client_id = up_cfg.get("client_id") or client_id
    up_client_secret = up_cfg.get("client_secret") or client_secret
    up_refresh_token = up_cfg.get("refresh_token") or refresh_token
    up_folder_id = up_cfg.get("folder_id") if up_cfg.get("refresh_token") else folder_id
    up_drive_account_id = up_cfg.get("drive_account_id") or drive_account_id

    if not video_id:
        print("Missing video_id!")
        sys.exit(1)

    print(f"=== Starting Cloud Transcoding for Video: {video_id} ===")
    print(f"Worker: {worker_name} ({worker_repo})")
    print(f"Target resolutions: {targets}")

    send_callback(callback_url, secret, {
        "videoId": video_id,
        "workerId": worker_id,
        "workerName": worker_name,
        "workerRepo": worker_repo,
        "quality": targets[0],
        "action": "progress",
        "progressPct": 2,
        "speed": "Fetching source"
    })

    work_dir = os.path.join(os.getcwd(), "work")
    os.makedirs(work_dir, exist_ok=True)
    input_path = os.path.join(work_dir, "input_source.bin")

    try:
        access_token = refresh_drive_token(client_id, client_secret, refresh_token) if refresh_token else None

        # 1. Build ordered download attempts: MHBCloud Resolver first (zero GDrive download quota), then GDrive API fallback
        mhb_backup_id = (payload.get("mhb_backup_id") or "").strip()
        mhb_resolver_url = (payload.get("mhb_resolver_url") or "https://new.driveshare.top/api/v1/resolve").strip()
        mhb_api_key = (payload.get("mhb_api_key") or "api001_409ab1cf0b0b3894ce46b15c96b20e8c").strip()
        resolved_source_url = (payload.get("resolved_source_url") or "").strip()
        src_url = (payload.get("source_url") or payload.get("sourceUrl") or "").strip()
        gdrive_file_id = payload.get("gdrive_file_id") or payload.get("gdriveFileId")

        attempts = []
        if mhb_backup_id:
            for label, u in resolve_mhb_candidates(mhb_backup_id, mhb_resolver_url, mhb_api_key):
                attempts.append((label, u, None))

        if resolved_source_url and all(existing[1] != resolved_source_url for existing in attempts):
            attempts.append(("payload:resolved_url", resolved_source_url, None))

        if src_url and ("drive.google.com" not in src_url.lower()) and all(existing[1] != src_url for existing in attempts):
            attempts.append(("payload:source_url", src_url, None))

        if gdrive_file_id and access_token:
            attempts.append((
                f"gdrive:fallback({gdrive_file_id})",
                f"https://www.googleapis.com/drive/v3/files/{gdrive_file_id}?alt=media",
                {"Authorization": f"Bearer {access_token}"}
            ))

        if not attempts:
            raise RuntimeError("No valid MHBCloud link or Google Drive source file ID provided!")

        video_stream = None
        total_duration = 1.0
        last_dl_err = None
        downloaded_via = None

        for label, url, req_headers in attempts:
            try:
                if os.path.exists(input_path):
                    os.remove(input_path)
                print(f"Fetching source via [{label}]...")
                download_file(url, input_path, headers=req_headers)
                video_stream, total_duration = probe_video_input(input_path)
                downloaded_via = label
                break
            except Exception as dl_err:
                last_dl_err = dl_err
                print(f"[Source Attempt Failed] {label}: {dl_err}")
                if os.path.exists(input_path):
                    try:
                        os.remove(input_path)
                    except OSError:
                        pass

        if not downloaded_via or video_stream is None:
            raise RuntimeError(f"All source download attempts failed. Last error: {last_dl_err}")

        v_stream_idx = int(video_stream.get("index") or 0)
        print(f"Source probed ({downloaded_via}): stream=0:{v_stream_idx}, duration={total_duration:.1f}s")

        # 2. Transcode each target quality
        stream_dir = os.path.join(work_dir, "stream")
        os.makedirs(stream_dir, exist_ok=True)

        specs = {
            "720p": {"height": 720, "bitrate": 1400, "maxrate": 1680, "bufsize": 2800},
            "480p": {"height": 480, "bitrate": 700, "maxrate": 840, "bufsize": 1400},
            "360p": {"height": 360, "bitrate": 400, "maxrate": 480, "bufsize": 800},
        }

        for quality in targets:
            spec = specs.get(quality, specs["720p"])
            h = spec["height"]
            br = spec["bitrate"]
            out_m3u8 = os.path.join(stream_dir, f"video_{quality}.m3u8")

            print(f"\n--- Transcoding {quality} ({h}p @ {br}k) with ultrafast ---")
            ffmpeg_cmd = [
                "ffmpeg", "-y", "-err_detect", "ignore_err",
                "-fflags", "+genpts+discardcorrupt",
                "-i", input_path,
                "-map", f"0:{v_stream_idx}", "-an",
                "-avoid_negative_ts", "make_zero",
                "-hls_time", "6",
                "-hls_playlist_type", "vod",
                "-hls_segment_type", "fmp4",
                "-hls_flags", "single_file",
                "-vf", f"scale=-2:{h}",
                "-c:v", "libx264",
                "-pix_fmt", "yuv420p",
                "-level:v", "4.1",
                "-preset", "ultrafast",
                "-threads", "0",
                "-b:v", f"{br}k",
                "-maxrate", f"{spec['maxrate']}k",
                "-bufsize", f"{spec['bufsize']}k",
                "-g", "150", "-keyint_min", "150",
                "-sc_threshold", "0",
                "-f", "hls",
                out_m3u8
            ]

            p = subprocess.Popen(
                ffmpeg_cmd,
                stderr=subprocess.PIPE,
                universal_newlines=True,
                bufsize=1
            )

            last_callback_time = time.time()
            time_regex = re.compile(r"time=(\d+):(\d+):(\d+\.\d+)")
            speed_regex = re.compile(r"speed=\s*([\d\.]+)x")

            for line in p.stderr:
                m_time = time_regex.search(line)
                if m_time:
                    cur_secs = int(m_time.group(1))*3600 + int(m_time.group(2))*60 + float(m_time.group(3))
                    pct = min(99, max(5, int((cur_secs / total_duration) * 100)))

                    now = time.time()
                    if now - last_callback_time >= 5:
                        m_spd = speed_regex.search(line)
                        speed_str = f"{m_spd.group(1)}x" if m_spd else "1.0x"
                        speed_val = float(m_spd.group(1)) if (m_spd and float(m_spd.group(1)) > 0) else 1.0
                        rem_sec = max(0, int((total_duration - cur_secs) / speed_val))

                        print(f"   [{quality}] {pct}% (speed: {speed_str}, eta: ~{rem_sec}s)")
                        send_callback(callback_url, secret, {
                            "videoId": video_id,
                            "workerId": worker_id,
                            "workerName": worker_name,
                            "workerRepo": worker_repo,
                            "quality": quality,
                            "action": "progress",
                            "progressPct": pct,
                            "speed": speed_str,
                            "etaSeconds": rem_sec
                        })
                        last_callback_time = now

            p.wait()
            if p.returncode != 0:
                raise RuntimeError(f"FFmpeg exited with code {p.returncode} during {quality} encode")

            out_m4s = os.path.join(stream_dir, f"video_{quality}.m4s")
            if not os.path.exists(out_m3u8) or not os.path.exists(out_m4s):
                raise RuntimeError(f"Output files missing for {quality}")

            print(f"   {quality} transcode finished! Uploading to Google Drive account #{up_drive_account_id}...")

            up_access_token = access_token
            if up_refresh_token:
                up_access_token = refresh_drive_token(up_client_id, up_client_secret, up_refresh_token)

            if (not up_folder_id) and (up_drive_account_id == drive_account_id) and master_file_id and up_access_token:
                resolved_pf = resolve_parent_folder(master_file_id, up_access_token)
                if resolved_pf:
                    up_folder_id = resolved_pf
                    print(f"   [Drive Upload] Resolved movie subfolder ID from master file: {up_folder_id}")

            m3u8_id, m3u8_sz = upload_to_drive(out_m3u8, up_folder_id, up_access_token, mime_type="application/vnd.apple.mpegurl")
            m4s_id, m4s_sz = upload_to_drive(out_m4s, up_folder_id, up_access_token, mime_type="video/iso.segment")

            send_callback(callback_url, secret, {
                "videoId": video_id,
                "workerId": worker_id,
                "workerName": worker_name,
                "workerRepo": worker_repo,
                "quality": quality,
                "action": "complete",
                "copies": [
                    {
                        "driveAccountId": up_drive_account_id,
                        "gdriveFileId": m3u8_id,
                        "fileSize": m3u8_sz,
                        "note": f"video_{quality}.m3u8"
                    },
                    {
                        "driveAccountId": up_drive_account_id,
                        "gdriveFileId": m4s_id,
                        "fileSize": m4s_sz,
                        "note": f"video_{quality}.m4s"
                    }
                ]
            })
            print(f"=== Quality {quality} successfully transcoded (source: {downloaded_via}) & registered! ===")

    except Exception as e:
        err_msg = str(e)
        print(f"\n[ERROR] Transcoding failed: {err_msg}")
        send_callback(callback_url, secret, {
            "videoId": video_id,
            "workerId": worker_id,
            "workerName": worker_name,
            "workerRepo": worker_repo,
            "quality": targets[0] if targets else "720p",
            "action": "fail",
            "driveAccountId": up_drive_account_id,
            "errorMessage": err_msg[:1000]
        })
        sys.exit(1)


if __name__ == "__main__":
    main()
