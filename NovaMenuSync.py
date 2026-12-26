#!/usr/bin/env python3
"""
NovaMenuSync - Real-time 2-way menu collaboration sync for Antigravity & Claude Code.
Zero third-party dependencies (100% Python stdlib). Supports both GUI and --cli headless mode,
Direct Live HTTP Sync (Host/Join) and Git Auto-Sync (GitHub).
"""

import argparse
import hashlib
import hmac
import http.server
import json
import os
import secrets
import shutil
import socket
import socketserver
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime
from pathlib import Path

IGNORED_DIRS = {
    ".git",
    ".sync_backups",
    ".sync_hub",
    "node_modules",
    "__pycache__",
    ".venv",
    "venv",
    "build",
    "dist",
}
IGNORED_SUFFIXES = (".tmp", ".swp", ".swo", ".bak", ".nova_tmp", ".DS_Store")
MAX_SYNC_BYTES = 20 * 1024 * 1024  # 20 MB per file


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def should_ignore_rel(rel_posix: str) -> bool:
    if not rel_posix:
        return True
    parts = rel_posix.split("/")
    for p in parts[:-1]:
        if p in IGNORED_DIRS:
            return True
    name = parts[-1]
    if name in IGNORED_DIRS or name.startswith(".nova_tmp"):
        return True
    for suf in IGNORED_SUFFIXES:
        if name.endswith(suf):
            return True
    return False


def scan_folder(root: Path) -> dict[str, dict]:
    """Return {rel_posix: {'sha256': str, 'size': int, 'mtime': float}} for all eligible files."""
    result: dict[str, dict] = {}
    if not root.exists():
        return result
    for dirpath, dirnames, filenames in os.walk(root):
        dirnames[:] = [d for d in dirnames if d not in IGNORED_DIRS and not d.startswith(".nova_tmp")]
        for fn in filenames:
            full = Path(dirpath) / fn
            try:
                rel = full.relative_to(root).as_posix()
            except ValueError:
                continue
            if should_ignore_rel(rel):
                continue
            try:
                st = full.stat()
                if not full.is_file() or st.st_size > MAX_SYNC_BYTES:
                    continue
                data = full.read_bytes()
                result[rel] = {
                    "sha256": sha256_bytes(data),
                    "size": len(data),
                    "mtime": st.st_mtime,
                }
            except OSError:
                continue
    return result


def backup_file(root: Path, rel_posix: str, reason: str = "conflict"):
    src = root / rel_posix
    if not src.exists() or not src.is_file():
        return None
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    dst = root / ".sync_backups" / f"{rel_posix}.{reason}.{ts}.bak"
    dst.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(src, dst)
    return dst


def atomic_write(root: Path, rel_posix: str, data: bytes):
    dst = root / rel_posix
    dst.parent.mkdir(parents=True, exist_ok=True)
    tmp = dst.parent / f".nova_tmp_{os.getpid()}_{threading.get_ident()}"
    tmp.write_bytes(data)
    os.replace(tmp, dst)


class SyncHubState:
    """Thread-safe authoritative state hosted by the Direct Host server."""

    def __init__(self, root: Path, token: str, log_fn):
        self.root = root
        self.store_dir = root / ".sync_hub"
        self.store_dir.mkdir(parents=True, exist_ok=True)
        self.token = token
        self.log = log_fn
        self.lock = threading.Lock()
        self.seq = 0
        self.files: dict[str, dict] = {}
        self._seed_from_disk()

    def _blob_path(self, rel_posix: str) -> Path:
        h = hashlib.sha256(rel_posix.encode("utf-8")).hexdigest()
        return self.store_dir / f"{h}.blob"

    def _seed_from_disk(self):
        scanned = scan_folder(self.root)
        with self.lock:
            for rel, meta in scanned.items():
                src = self.root / rel
                try:
                    data = src.read_bytes()
                    self._blob_path(rel).write_bytes(data)
                    self.seq += 1
                    self.files[rel] = {
                        "sha256": meta["sha256"],
                        "size": meta["size"],
                        "seq": self.seq,
                        "author": "host-init",
                        "deleted": False,
                    }
                except OSError:
                    pass

    def check_token(self, provided: str) -> bool:
        if not self.token:
            return True
        return hmac.compare_digest(self.token.encode("utf-8"), provided.encode("utf-8"))

    def get_manifest(self) -> dict:
        with self.lock:
            return {
                "seq": self.seq,
                "files": {k: dict(v) for k, v in self.files.items()},
            }

    def get_blob(self, rel_posix: str) -> bytes | None:
        with self.lock:
            info = self.files.get(rel_posix)
            if not info or info.get("deleted"):
                return None
            bp = self._blob_path(rel_posix)
            return bp.read_bytes() if bp.exists() else None

    def put_file(self, rel_posix: str, data: bytes, author: str) -> dict:
        if should_ignore_rel(rel_posix) or len(data) > MAX_SYNC_BYTES:
            raise ValueError("Invalid or oversized sync path")
        digest = sha256_bytes(data)
        with self.lock:
            cur = self.files.get(rel_posix)
            if cur and not cur.get("deleted") and cur["sha256"] == digest:
                return {"status": "unchanged", "sha256": digest, "seq": cur["seq"]}
            self._blob_path(rel_posix).write_bytes(data)
            self.seq += 1
            self.files[rel_posix] = {
                "sha256": digest,
                "size": len(data),
                "seq": self.seq,
                "author": author,
                "deleted": False,
            }
            seq_now = self.seq
        self.log(f"[HUB] <- {author} updated {rel_posix} ({len(data)} B, seq={seq_now})")
        return {"status": "ok", "sha256": digest, "seq": seq_now}

    def delete_file(self, rel_posix: str, author: str) -> dict:
        with self.lock:
            cur = self.files.get(rel_posix)
            if not cur or cur.get("deleted"):
                return {"status": "already_deleted", "seq": self.seq}
            self.seq += 1
            cur["deleted"] = True
            cur["seq"] = self.seq
            cur["author"] = author
            bp = self._blob_path(rel_posix)
            if bp.exists():
                bp.unlink()
            seq_now = self.seq
        self.log(f"[HUB] <- {author} deleted {rel_posix} (seq={seq_now})")
        return {"status": "deleted", "seq": seq_now}


class ThreadedHTTPServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True
    allow_reuse_address = True


def make_handler(hub: SyncHubState):
    class SyncHandler(http.server.BaseHTTPRequestHandler):
        def log_message(self, format, *args):
            return  # silence noisy default stdout

        def _send_json(self, code: int, obj: dict):
            raw = json.dumps(obj).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def _auth_params(self):
            parsed = urllib.parse.urlparse(self.path)
            qs = urllib.parse.parse_qs(parsed.query)
            token = qs.get("token", [""])[0] or self.headers.get("X-Sync-Token", "")
            if not hub.check_token(token):
                self._send_json(403, {"error": "invalid token"})
                return None, None
            return parsed.path, qs

        def do_GET(self):
            path, qs = self._auth_params()
            if path is None:
                return
            if path == "/ping":
                self._send_json(200, {"status": "ok", "seq": hub.seq})
            elif path == "/manifest":
                self._send_json(200, hub.get_manifest())
            elif path == "/file":
                rel = qs.get("path", [""])[0]
                blob = hub.get_blob(rel)
                if blob is None:
                    self._send_json(404, {"error": "not found"})
                    return
                self.send_response(200)
                self.send_header("Content-Type", "application/octet-stream")
                self.send_header("Content-Length", str(len(blob)))
                self.end_headers()
                self.wfile.write(blob)
            else:
                self._send_json(404, {"error": "unknown endpoint"})

        def do_POST(self):
            path, qs = self._auth_params()
            if path is None:
                return
            try:
                cl = int(self.headers.get("Content-Length", "0"))
            except ValueError:
                cl = 0
            if cl > MAX_SYNC_BYTES:
                self._send_json(413, {"error": "file too large"})
                return
            body = self.rfile.read(cl) if cl > 0 else b""
            rel = qs.get("path", [""])[0]
            author = qs.get("author", ["peer"])[0]
            if path == "/push":
                try:
                    res = hub.put_file(rel, body, author)
                    self._send_json(200, res)
                except ValueError as e:
                    self._send_json(400, {"error": str(e)})
            elif path == "/delete":
                res = hub.delete_file(rel, author)
                self._send_json(200, res)
            else:
                self._send_json(404, {"error": "unknown endpoint"})

    return SyncHandler


class DirectSyncClient:
    """Polls local folder AND remote SyncHubState for two-way live sync."""

    def __init__(self, root: Path, base_url: str, token: str, author: str, log_fn, interval: float = 1.0):
        self.root = root
        self.base_url = base_url.rstrip("/")
        self.token = token
        self.author = author
        self.log = log_fn
        self.interval = interval
        self.stop_event = threading.Event()
        self.known_hashes: dict[str, str] = {}
        self.known_seqs: dict[str, int] = {}
        self._thread: threading.Thread | None = None

    def _req(self, method: str, path_and_qs: str, data: bytes | None = None, timeout: float = 8.0) -> bytes:
        sep = "&" if "?" in path_and_qs else "?"
        url = f"{self.base_url}{path_and_qs}{sep}token={urllib.parse.quote(self.token)}"
        req = urllib.request.Request(url, data=data, method=method)
        req.add_header("X-Sync-Token", self.token)
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.read()

    def start(self):
        self.root.mkdir(parents=True, exist_ok=True)
        # Seed known_hashes from current disk? No — if joining an existing hub with empty or matching dir,
        # pull remote first if local dir is empty, otherwise let first tick reconcile cleanly.
        self._bootstrap_initial_state()
        self._thread = threading.Thread(target=self._loop, daemon=True)
        self._thread.start()

    def _bootstrap_initial_state(self):
        try:
            manifest = json.loads(self._req("GET", "/manifest").decode("utf-8"))
        except Exception as e:
            self.log(f"[SYNC] Waiting for hub at {self.base_url}: {e}")
            return
        local = scan_folder(self.root)
        remote_files = manifest.get("files", {})
        for rel, rmeta in remote_files.items():
            if rmeta.get("deleted"):
                self.known_seqs[rel] = rmeta.get("seq", 0)
                continue
            lmeta = local.get(rel)
            if not lmeta:
                self._download_and_apply(rel, rmeta, save_conflict_bak=False)
            elif lmeta["sha256"] == rmeta["sha256"]:
                self.known_hashes[rel] = rmeta["sha256"]
                self.known_seqs[rel] = rmeta["seq"]
            else:
                # Local and remote both have initial version -> download remote if non-empty hub, save backup of local
                self._download_and_apply(rel, rmeta, save_conflict_bak=True)

        # Push any extra local files not present on hub yet
        for rel, lmeta in local.items():
            if rel not in remote_files or remote_files[rel].get("deleted"):
                self._upload_file(rel, lmeta["sha256"])

    def _download_and_apply(self, rel: str, rmeta: dict, save_conflict_bak: bool):
        qs = f"/file?path={urllib.parse.quote(rel)}"
        raw = self._req("GET", qs)
        if save_conflict_bak:
            bak = backup_file(self.root, rel, reason="pre_sync")
            if bak:
                self.log(f"[BACKUP] Saved local copy -> {bak.relative_to(self.root)}")
        atomic_write(self.root, rel, raw)
        self.known_hashes[rel] = sha256_bytes(raw)
        self.known_seqs[rel] = rmeta.get("seq", 0)
        self.log(f"[PULL] <- {rmeta.get('author', 'peer')}: {rel} ({len(raw)} B)")

    def _upload_file(self, rel: str, digest: str):
        full = self.root / rel
        if not full.exists():
            return
        data = full.read_bytes()
        qs = f"/push?path={urllib.parse.quote(rel)}&author={urllib.parse.quote(self.author)}"
        resp = json.loads(self._req("POST", qs, data=data).decode("utf-8"))
        self.known_hashes[rel] = resp.get("sha256", digest)
        self.known_seqs[rel] = resp.get("seq", self.known_seqs.get(rel, 0))
        if resp.get("status") == "ok":
            self.log(f"[PUSH] -> {rel} ({len(data)} B)")

    def sync_once(self):
        manifest = json.loads(self._req("GET", "/manifest").decode("utf-8"))
        remote_files = manifest.get("files", {})
        local = scan_folder(self.root)

        # 1. Apply remote changes / deletions
        for rel, rmeta in remote_files.items():
            if should_ignore_rel(rel):
                continue
            r_seq = rmeta.get("seq", 0)
            prev_seq = self.known_seqs.get(rel, -1)
            lmeta = local.get(rel)

            if rmeta.get("deleted"):
                if r_seq > prev_seq:
                    if lmeta and lmeta["sha256"] != self.known_hashes.get(rel):
                        bak = backup_file(self.root, rel, reason="deleted_conflict")
                        if bak:
                            self.log(f"[BACKUP] Deleted remotely, kept local -> {bak.relative_to(self.root)}")
                    target = self.root / rel
                    if target.exists():
                        backup_file(self.root, rel, reason="remote_delete")
                        target.unlink()
                        self.log(f"[PULL DEL] <- {rmeta.get('author', 'peer')} removed {rel}")
                    self.known_hashes.pop(rel, None)
                    self.known_seqs[rel] = r_seq
                continue

            if r_seq > prev_seq and (not lmeta or lmeta["sha256"] != rmeta["sha256"]):
                local_also_dirty = (
                    lmeta is not None
                    and rel in self.known_hashes
                    and lmeta["sha256"] != self.known_hashes[rel]
                )
                self._download_and_apply(rel, rmeta, save_conflict_bak=local_also_dirty)
            elif lmeta and lmeta["sha256"] == rmeta["sha256"]:
                self.known_hashes[rel] = rmeta["sha256"]
                self.known_seqs[rel] = r_seq

        # Refresh local scan after pulls before computing pushes
        local_after = scan_folder(self.root)

        # 2. Push local creations / updates
        for rel, lmeta in local_after.items():
            prev_hash = self.known_hashes.get(rel)
            if prev_hash != lmeta["sha256"]:
                self._upload_file(rel, lmeta["sha256"])

        # 3. Propagate local deletions (files that were previously known locally and are now gone)
        for rel in list(self.known_hashes.keys()):
            if rel not in local_after:
                rmeta = remote_files.get(rel)
                if rmeta and not rmeta.get("deleted"):
                    qs = f"/delete?path={urllib.parse.quote(rel)}&author={urllib.parse.quote(self.author)}"
                    resp = json.loads(self._req("POST", qs, data=b"").decode("utf-8"))
                    self.known_seqs[rel] = resp.get("seq", self.known_seqs.get(rel, 0))
                    self.log(f"[PUSH DEL] -> {rel}")
                self.known_hashes.pop(rel, None)

    def _loop(self):
        self.log(f"[SYNC] Direct live sync active on {self.root}")
        while not self.stop_event.is_set():
            try:
                self.sync_once()
            except urllib.error.HTTPError as e:
                self.log(f"[HTTP ERROR] {e.code}: {e.reason}")
            except Exception as e:
                self.log(f"[WAIT] {e}")
            self.stop_event.wait(self.interval)

    def stop(self):
        self.stop_event.set()
        if self._thread:
            self._thread.join(timeout=2.0)


class GitAutoSync:
    """Watches a Git working tree and syncs automatically via pull --rebase + commit + push."""

    def __init__(self, root: Path, branch: str, author: str, log_fn, interval: float = 1.0):
        self.root = root
        self.branch = branch.strip() or "main"
        self.author = author
        self.log = log_fn
        self.interval = interval
        self.stop_event = threading.Event()
        self._thread: threading.Thread | None = None

    def _git(self, *args: str) -> tuple[int, str]:
        extra = {}
        if sys.platform == "win32":
            si = subprocess.STARTUPINFO()
            si.dwFlags |= subprocess.STARTF_USESHOWWINDOW
            si.wShowWindow = subprocess.SW_HIDE
            extra["startupinfo"] = si
            extra["creationflags"] = getattr(subprocess, "CREATE_NO_WINDOW", 0x08000000)

        p = subprocess.run(
            ["git", *args],
            cwd=str(self.root),
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            **extra,
        )
        # Preserve leading space in `git status --porcelain` (" M file.js"); only trim trailing whitespace.
        out = p.stdout.rstrip("\r\n")
        if p.stderr and p.stderr.strip():
            out = (out + "\n" + p.stderr.strip()).strip("\r\n")
        return p.returncode, out

    def start(self):
        if not (self.root / ".git").exists():
            raise RuntimeError(f"{self.root} is not a git repository (.git not found).")
        self._thread = threading.Thread(target=self._loop, daemon=True)
        self._thread.start()

    def _ensure_backup_if_dirty(self):
        code, st = self._git("status", "--porcelain")
        if code != 0 or not st.strip():
            return []
        changed = []
        for line in st.splitlines():
            if len(line) >= 4:
                rel = line[3:].strip().strip('"').split(" -> ")[-1]
                if rel:
                    changed.append(rel)
        return changed

    def sync_once(self):
        dirty = self._ensure_backup_if_dirty()
        if dirty:
            self.log(f"[DETECTED] File change in folder: {', '.join(dirty[:4])}")
            # Save quick backup snapshot before pull/rebase in case both edited same lines
            for rel in dirty[:10]:
                backup_file(self.root, rel, reason="git_autosave")
            self._git("add", "-A")
            msg = f"AutoSync ({self.author}): {', '.join(dirty[:4])}"
            n_code, n_out = self._git("config", "--get", "user.name")
            e_code, e_out = self._git("config", "--get", "user.email")
            commit_args = []
            if n_code != 0 or not n_out.strip() or e_code != 0 or not e_out.strip():
                safe_author = "".join(c for c in self.author if c.isalnum() or c in "-_") or "NovaPeer"
                commit_args = ["-c", f"user.name={safe_author}", "-c", f"user.email={safe_author}@novamenusync.local"]
            c_code, c_out = self._git(*commit_args, "commit", "-m", msg)
            if c_code == 0:
                self.log(f"[GIT] Committed: {msg}")
            elif "nothing to commit" not in c_out.lower():
                self.log(f"[GIT COMMIT] {c_out}")

        f_code, f_out = self._git("fetch", "origin", self.branch)
        if f_code != 0:
            if f_out.strip():
                self.log(f"[GIT FETCH ERR] {f_out.strip()}")
            return

        _, behind_out = self._git("rev-list", "--count", f"HEAD..origin/{self.branch}")
        _, ahead_out = self._git("rev-list", "--count", f"origin/{self.branch}..HEAD")
        behind = int(behind_out.strip()) if behind_out.strip().isdigit() else 0
        ahead = int(ahead_out.strip()) if ahead_out.strip().isdigit() else 0

        if behind > 0:
            p_code, p_out = self._git("pull", "--rebase", "origin", self.branch)
            if p_code == 0:
                self.log(f"[GIT PULL] Received {behind} update(s) from origin/{self.branch}")
            else:
                self._git("rebase", "--abort")
                self.log(f"[GIT CONFLICT] Auto-rebase failed; kept local backups in .sync_backups/: {p_out}")
                return

        if ahead > 0 or dirty:
            push_code, push_out = self._git("push", "origin", self.branch)
            if push_code == 0:
                self.log(f"[GIT PUSH] Sent changes to origin/{self.branch}")
            else:
                self.log(f"[GIT PUSH ERR] {push_out}")

    def _loop(self):
        self.log(f"[GIT] Git Auto-Sync started on {self.root} (branch: {self.branch})")
        while not self.stop_event.is_set():
            try:
                self.sync_once()
            except Exception as e:
                self.log(f"[GIT ERR] {e}")
            self.stop_event.wait(self.interval)

    def stop(self):
        self.stop_event.set()
        if self._thread:
            self._thread.join(timeout=2.0)


class SyncController:
    def __init__(self, log_fn):
        self.log = log_fn
        self.server: ThreadedHTTPServer | None = None
        self.server_thread: threading.Thread | None = None
        self.client: DirectSyncClient | None = None
        self.git_sync: GitAutoSync | None = None

    def start_host(self, root: Path, port: int, token: str, author: str):
        self.stop()
        root.mkdir(parents=True, exist_ok=True)
        hub = SyncHubState(root, token, self.log)
        handler_cls = make_handler(hub)
        self.server = ThreadedHTTPServer(("0.0.0.0", port), handler_cls)
        self.server_thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.server_thread.start()
        self.log(f"[HOST] Listening on 0.0.0.0:{port} (local IP guesses: {', '.join(get_local_ips())})")
        self.client = DirectSyncClient(root, f"http://127.0.0.1:{port}", token, author, self.log)
        self.client.start()

    def start_join(self, root: Path, url: str, token: str, author: str):
        self.stop()
        root.mkdir(parents=True, exist_ok=True)
        self.client = DirectSyncClient(root, url, token, author, self.log)
        self.client.start()

    def start_git(self, root: Path, branch: str, author: str):
        self.stop()
        self.git_sync = GitAutoSync(root, branch, author, self.log)
        self.git_sync.start()

    def stop(self):
        if self.client:
            self.client.stop()
            self.client = None
        if self.git_sync:
            self.git_sync.stop()
            self.git_sync = None
        if self.server:
            try:
                self.server.shutdown()
                self.server.server_close()
            except Exception:
                pass
            self.server = None
            self.log("[SYNC] Stopped.")


def get_local_ips() -> list[str]:
    ips = []
    try:
        hostname = socket.gethostname()
        for info in socket.getaddrinfo(hostname, None, socket.AF_INET):
            ip = info[4][0]
            if not ip.startswith("127.") and ip not in ips:
                ips.append(ip)
    except Exception:
        pass
    return ips or ["127.0.0.1"]


def build_claude_prompt(mode: str, folder: str, url: str, token: str, branch: str) -> str:
    if mode == "git":
        return f"""We are co-developing our Animal Company mod menu live together (I'm using Antigravity, you are Claude Code for Itay).
Our changes stay synced automatically in real time via a shared Git repository.

Please set this up on Itay's PC:
1. Ask Itay for (or check) the shared GitHub repository URL for the menu project, then `git clone` it locally (for example into `~/NovaMenuShared`).
2. Ensure `NovaMenuSync.py` is in the repo root (if it's already there after `git clone`, run it; otherwise create it or pull `main`), and run the background live auto-sync daemon:
   `python3 NovaMenuSync.py --cli --mode git --dir . --branch {branch} --name Itay`
3. From now on, whenever Itay asks you to edit the menu files in that folder, ALWAYS check for fresh remote updates before editing (`git status` / latest file contents) and write clean edits so `NovaMenuSync.py` pushes them automatically to Antigravity within ~2 seconds.
4. Keep backups clean (`.sync_backups/` is gitignored) and warn Itay immediately if a merge conflict ever appears."""

    connect_url = url if mode == "join" else f"http://<MY_IP_OR_TUNNEL>:8765"
    return f"""We are co-developing our Animal Company mod menu live in real time (I'm using Antigravity on my PC, you are Claude Code for Itay).
We have a live 2-way sync tool `NovaMenuSync.py` running in Direct Hub mode so every file edit I make syncs to Itay's folder within ~1 second and every edit you make syncs back to me automatically.

Please set up Itay's side right now:
1. Create a working folder on Itay's PC for the synced menu, e.g. `~/NovaMenuShared` (or the folder Itay specifies).
2. Confirm with Itay the Sync URL (`{connect_url}`) and Room Token (`{token}`), and obtain `NovaMenuSync.py` (or create it if Itay passes the script).
3. Start the live 2-way sync watcher in headless CLI mode in a background terminal/process:
   `python NovaMenuSync.py --cli --mode join --dir ./NovaMenuShared --url "{connect_url}" --token "{token}" --name Itay`
4. Wait 2 seconds for the initial `[PULL]` of the menu files into `./NovaMenuShared`.
5. Working rule for all edits going forward: ALWAYS re-read a file right before editing it (because Antigravity's edits update files on disk live every ~1.2s), and edit directly inside `./NovaMenuShared` so changes sync back automatically. Never delete `.sync_backups/` (it holds automatic safety backups if both sides edit simultaneously)."""


def launch_gui(default_dir: Path):
    import tkinter as tk
    from tkinter import filedialog, messagebox, scrolledtext, ttk

    root_win = tk.Tk()
    root_win.title("NovaMenuSync — Live Antigravity <-> Claude Code Sync")
    root_win.geometry("820x660")
    root_win.configure(bg="#0B0C10")

    style = ttk.Style()
    style.theme_use("clam")
    style.configure("TLabel", background="#0B0C10", foreground="#E5E7EB", font=("Segoe UI", 10))
    style.configure("Header.TLabel", background="#0B0C10", foreground="#FFFFFF", font=("Segoe UI", 14, "bold"))
    style.configure("TRadiobutton", background="#11131A", foreground="#E5E7EB", font=("Segoe UI", 10))

    log_lock = threading.Lock()

    def append_log(msg: str):
        ts = datetime.now().strftime("%H:%M:%S")
        line = f"[{ts}] {msg}\n"

        def _ui():
            with log_lock:
                log_box.configure(state=tk.NORMAL)
                log_box.insert(tk.END, line)
                log_box.see(tk.END)
                log_box.configure(state=tk.DISABLED)

        root_win.after(0, _ui)

    ctrl = SyncController(append_log)

    top = tk.Frame(root_win, bg="#0B0C10")
    top.pack(fill=tk.X, padx=16, pady=(14, 8))
    ttk.Label(top, text="NovaMenuSync — Live Menu Collaboration", style="Header.TLabel").pack(side=tk.LEFT)
    status_lbl = tk.Label(top, text="IDLE", bg="#1F2330", fg="#9CA3AF", padx=12, pady=4, font=("Segoe UI", 9, "bold"))
    status_lbl.pack(side=tk.RIGHT)

    card = tk.Frame(root_win, bg="#11131A", highlightbackground="#1F2330", highlightthickness=1)
    card.pack(fill=tk.X, padx=16, pady=6)

    dir_var = tk.StringVar(value=str(default_dir))
    name_var = tk.StringVar(value="Antigravity")
    mode_var = tk.StringVar(value="host")
    port_var = tk.StringVar(value="8765")
    url_var = tk.StringVar(value=f"http://{get_local_ips()[0]}:8765")
    token_var = tk.StringVar(value=secrets.token_urlsafe(8))
    branch_var = tk.StringVar(value="main")

    # Row 0: Folder
    r0 = tk.Frame(card, bg="#11131A")
    r0.pack(fill=tk.X, padx=12, pady=(10, 6))
    tk.Label(r0, text="Menu Folder:", bg="#11131A", fg="#9CA3AF", width=13, anchor="w").pack(side=tk.LEFT)
    tk.Entry(r0, textvariable=dir_var, bg="#181B24", fg="#F9FAFB", insertbackground="white", relief=tk.FLAT).pack(
        side=tk.LEFT, fill=tk.X, expand=True, padx=(0, 8), ipady=5
    )

    def browse_dir():
        picked = filedialog.askdirectory(initialdir=dir_var.get())
        if picked:
            dir_var.set(picked)

    def copy_lavity_here():
        src = Path(r"C:\Users\User\Downloads\LAVITY_QUEST_menu.js")
        if not src.exists():
            messagebox.showwarning("Not Found", f"File not found:\n{src}")
            return
        dst_dir = Path(dir_var.get())
        dst_dir.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src, dst_dir / src.name)
        append_log(f"Copied {src.name} into {dst_dir}")

    tk.Button(r0, text="Browse", command=browse_dir, bg="#1F2330", fg="#E5E7EB", relief=tk.FLAT, padx=10).pack(side=tk.LEFT, padx=(0, 6))
    tk.Button(r0, text="+ Copy Lavity", command=copy_lavity_here, bg="#172554", fg="#93C5FD", relief=tk.FLAT, padx=10).pack(side=tk.LEFT)

    # Row 1: Name & Mode
    r1 = tk.Frame(card, bg="#11131A")
    r1.pack(fill=tk.X, padx=12, pady=6)
    tk.Label(r1, text="Your Name:", bg="#11131A", fg="#9CA3AF", width=13, anchor="w").pack(side=tk.LEFT)
    tk.Entry(r1, textvariable=name_var, bg="#181B24", fg="#F9FAFB", insertbackground="white", relief=tk.FLAT, width=16).pack(
        side=tk.LEFT, padx=(0, 14), ipady=4
    )
    ttk.Radiobutton(r1, text="Direct Host (Server)", variable=mode_var, value="host").pack(side=tk.LEFT, padx=6)
    ttk.Radiobutton(r1, text="Direct Join (Client)", variable=mode_var, value="join").pack(side=tk.LEFT, padx=6)
    ttk.Radiobutton(r1, text="Git Auto-Sync", variable=mode_var, value="git").pack(side=tk.LEFT, padx=6)

    # Row 2: Connection params
    r2 = tk.Frame(card, bg="#11131A")
    r2.pack(fill=tk.X, padx=12, pady=(6, 12))
    tk.Label(r2, text="Host URL / Port:", bg="#11131A", fg="#9CA3AF", width=13, anchor="w").pack(side=tk.LEFT)
    tk.Entry(r2, textvariable=url_var, bg="#181B24", fg="#F9FAFB", insertbackground="white", relief=tk.FLAT, width=26).pack(
        side=tk.LEFT, padx=(0, 8), ipady=4
    )
    tk.Entry(r2, textvariable=port_var, bg="#181B24", fg="#F9FAFB", insertbackground="white", relief=tk.FLAT, width=7).pack(
        side=tk.LEFT, padx=(0, 12), ipady=4
    )
    tk.Label(r2, text="Token:", bg="#11131A", fg="#9CA3AF").pack(side=tk.LEFT)
    tk.Entry(r2, textvariable=token_var, bg="#181B24", fg="#F9FAFB", insertbackground="white", relief=tk.FLAT, width=14).pack(
        side=tk.LEFT, padx=(4, 12), ipady=4
    )
    tk.Label(r2, text="Branch:", bg="#11131A", fg="#9CA3AF").pack(side=tk.LEFT)
    tk.Entry(r2, textvariable=branch_var, bg="#181B24", fg="#F9FAFB", insertbackground="white", relief=tk.FLAT, width=8).pack(
        side=tk.LEFT, padx=(4, 0), ipady=4
    )

    # Action buttons
    btns = tk.Frame(root_win, bg="#0B0C10")
    btns.pack(fill=tk.X, padx=16, pady=8)

    def start_sync():
        try:
            root_path = Path(dir_var.get().strip())
            author = name_var.get().strip() or "Antigravity"
            m = mode_var.get()
            if m == "host":
                ctrl.start_host(root_path, int(port_var.get().strip()), token_var.get().strip(), author)
                status_lbl.configure(text=f"HOST :{port_var.get()}", bg="#0C2D22", fg="#34D399")
            elif m == "join":
                ctrl.start_join(root_path, url_var.get().strip(), token_var.get().strip(), author)
                status_lbl.configure(text="JOINED", bg="#172554", fg="#93C5FD")
            else:
                ctrl.start_git(root_path, branch_var.get().strip(), author)
                status_lbl.configure(text="GIT SYNC", bg="#241C0F", fg="#FBBF24")
        except Exception as e:
            messagebox.showerror("Sync Error", str(e))

    def stop_sync():
        ctrl.stop()
        status_lbl.configure(text="IDLE", bg="#1F2330", fg="#9CA3AF")

    def copy_claude_prompt():
        m = mode_var.get()
        prompt_mode = "git" if m == "git" else "join"
        p_txt = build_claude_prompt(
            prompt_mode,
            dir_var.get().strip(),
            f"http://{get_local_ips()[0]}:{port_var.get().strip()}" if m == "host" else url_var.get().strip(),
            token_var.get().strip(),
            branch_var.get().strip(),
        )
        root_win.clipboard_clear()
        root_win.clipboard_append(p_txt)
        append_log("Copied ready-to-send prompt for Itay's Claude Code to clipboard!")
        messagebox.showinfo("Copied!", "Prompt for Itay's Claude Code copied to clipboard.")

    tk.Button(btns, text="▶ Start Live Sync", command=start_sync, bg="#059669", fg="white", font=("Segoe UI", 10, "bold"), relief=tk.FLAT, padx=16, pady=7).pack(side=tk.LEFT, padx=(0, 8))
    tk.Button(btns, text="■ Stop", command=stop_sync, bg="#991B1B", fg="white", font=("Segoe UI", 10, "bold"), relief=tk.FLAT, padx=14, pady=7).pack(side=tk.LEFT, padx=(0, 8))
    tk.Button(btns, text="Copy Prompt for Itay's Claude Code", command=copy_claude_prompt, bg="#4F46E5", fg="white", font=("Segoe UI", 10, "bold"), relief=tk.FLAT, padx=14, pady=7).pack(side=tk.RIGHT)

    log_box = scrolledtext.ScrolledText(
        root_win, bg="#0E1015", fg="#D1D5DB", font=("Consolas", 10), relief=tk.FLAT, state=tk.DISABLED
    )
    log_box.pack(fill=tk.BOTH, expand=True, padx=16, pady=(4, 14))

    append_log("Ready. Pick your Menu folder, start Host (or Git Sync), and send the Claude Code prompt to Itay.")

    def on_close():
        ctrl.stop()
        root_win.destroy()

    root_win.protocol("WM_DELETE_WINDOW", on_close)
    root_win.mainloop()


def get_state_dir() -> Path:
    if sys.platform == "win32":
        d = Path(os.environ.get("LOCALAPPDATA", str(Path.home()))) / "NovaMenuSync"
    else:
        d = Path.home() / ".nova_menu_sync"
    d.mkdir(parents=True, exist_ok=True)
    return d


def get_config_path() -> Path:
    if getattr(sys, "frozen", False):
        exe_cfg = Path(sys.executable).resolve().parent / "sync_config.json"
        if exe_cfg.exists():
            return exe_cfg
    return get_state_dir() / "sync_config.json"


def is_pid_running(pid: int) -> bool:
    if pid <= 0:
        return False
    if sys.platform == "win32":
        try:
            import ctypes
            kernel32 = ctypes.windll.kernel32
            h = kernel32.OpenProcess(0x1000, False, pid)
            if not h:
                return False
            code = ctypes.c_ulong(0)
            ok = kernel32.GetExitCodeProcess(h, ctypes.byref(code))
            kernel32.CloseHandle(h)
            return bool(ok and code.value == 259)
        except Exception:
            return False
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False


def acquire_single_instance(state_dir: Path) -> bool:
    pid_file = state_dir / "nova_sync.pid"
    if pid_file.exists():
        try:
            old_pid = int(pid_file.read_text(encoding="utf-8").strip())
            if old_pid != os.getpid() and is_pid_running(old_pid):
                return False
        except Exception:
            pass
    pid_file.write_text(str(os.getpid()), encoding="utf-8")
    return True


def release_single_instance(state_dir: Path):
    pid_file = state_dir / "nova_sync.pid"
    try:
        if pid_file.exists() and pid_file.read_text(encoding="utf-8").strip() == str(os.getpid()):
            pid_file.unlink()
    except Exception:
        pass


def save_sync_config(mode: str, root_dir: Path, branch: str, name: str, interval: float, url: str = "", token: str = ""):
    cfg = {
        "mode": mode,
        "dir": str(root_dir.resolve()),
        "branch": branch,
        "name": name,
        "interval": interval,
        "url": url,
        "token": token,
    }
    raw = json.dumps(cfg, indent=2)
    (get_state_dir() / "sync_config.json").write_text(raw, encoding="utf-8")
    if getattr(sys, "frozen", False):
        try:
            (Path(sys.executable).resolve().parent / "sync_config.json").write_text(raw, encoding="utf-8")
        except Exception:
            pass


def build_daemon_command(root_dir: Path, branch: str, name: str, interval: float) -> list[str]:
    if getattr(sys, "frozen", False):
        cmd_base = [str(Path(sys.executable).resolve())]
    else:
        py = Path(sys.executable).resolve()
        if sys.platform == "win32":
            pyw = py.with_name("pythonw.exe")
            if pyw.exists():
                py = pyw
        cmd_base = [str(py), str(Path(__file__).resolve())]
    return cmd_base + [
        "--daemon",
        "--mode", "git",
        "--dir", str(root_dir.resolve()),
        "--branch", branch,
        "--name", name,
        "--interval", str(interval),
    ]


def spawn_detached_daemon(cmd: list[str]):
    kwargs = {}
    if sys.platform == "win32":
        si = subprocess.STARTUPINFO()
        si.dwFlags |= subprocess.STARTF_USESHOWWINDOW
        si.wShowWindow = subprocess.SW_HIDE
        kwargs["startupinfo"] = si
        kwargs["creationflags"] = getattr(subprocess, "CREATE_NO_WINDOW", 0x08000000) | getattr(subprocess, "DETACHED_PROCESS", 0x00000008)
    else:
        kwargs["start_new_session"] = True
    subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, stdin=subprocess.DEVNULL, **kwargs)


def install_startup(args):
    root_dir = Path(args.dir).resolve()
    save_sync_config(args.mode, root_dir, args.branch, args.name, args.interval, args.url, args.token)
    cmd = build_daemon_command(root_dir, args.branch, args.name, args.interval)

    if sys.platform == "win32":
        import winreg
        cmd_str = subprocess.list2cmdline(cmd)
        with winreg.OpenKey(winreg.HKEY_CURRENT_USER, r"Software\Microsoft\Windows\CurrentVersion\Run", 0, winreg.KEY_SET_VALUE) as k:
            winreg.SetValueEx(k, "NovaMenuSync", 0, winreg.REG_SZ, cmd_str)
        print(f"[STARTUP] Installed Windows Registry Run entry: {cmd_str}")
    elif sys.platform == "darwin":
        plist_dir = Path.home() / "Library" / "LaunchAgents"
        plist_dir.mkdir(parents=True, exist_ok=True)
        plist_path = plist_dir / "com.novamenu.sync.plist"
        args_xml = "\n".join(f"        <string>{a}</string>" for a in cmd)
        plist = f"""<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
    <key>Label</key><string>com.novamenu.sync</string>
    <key>ProgramArguments</key>
    <array>
{args_xml}
    </array>
    <key>RunAtLoad</key><true/>
    <key>KeepAlive</key><true/>
</dict>
</plist>
"""
        plist_path.write_text(plist, encoding="utf-8")
        subprocess.run(["launchctl", "unload", str(plist_path)], capture_output=True)
        subprocess.run(["launchctl", "load", "-w", str(plist_path)], capture_output=True)
        print(f"[STARTUP] Installed macOS LaunchAgent: {plist_path}")
    else:
        autostart_dir = Path.home() / ".config" / "autostart"
        autostart_dir.mkdir(parents=True, exist_ok=True)
        exec_line = " ".join(f'"{c}"' if " " in c else c for c in cmd)
        desktop = autostart_dir / "novamenusync.desktop"
        desktop.write_text(
            f"[Desktop Entry]\nType=Application\nName=NovaMenuSync\nExec={exec_line}\nX-GNOME-Autostart-enabled=true\n",
            encoding="utf-8",
        )
        print(f"[STARTUP] Installed Linux autostart desktop file: {desktop}")

    if not args.no_start:
        spawn_detached_daemon(cmd)
        print("[DAEMON] Started background sync process.")


def run_daemon(args):
    state_dir = get_state_dir()
    if not acquire_single_instance(state_dir):
        return

    log_path = state_dir / "nova_sync.log"
    log_lock = threading.Lock()

    def daemon_log(msg: str):
        ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        line = f"[{ts}] {msg}\n"
        with log_lock:
            try:
                if log_path.exists() and log_path.stat().st_size > 262144:
                    tail = log_path.read_text(encoding="utf-8", errors="replace")[-65536:]
                    log_path.write_text(tail, encoding="utf-8")
                with open(log_path, "a", encoding="utf-8") as f:
                    f.write(line)
            except Exception:
                pass

    ctrl = SyncController(daemon_log)
    root_path = Path(args.dir).resolve()
    daemon_log(f"[BOOT] NovaMenuSync background daemon active on {root_path} (interval={args.interval}s)")
    try:
        if args.mode == "host":
            ctrl.start_host(root_path, args.port, args.token, args.name)
        elif args.mode == "join":
            ctrl.start_join(root_path, args.url, args.token, args.name)
        else:
            ctrl.start_git(root_path, args.branch, args.name)
            if ctrl.git_sync:
                ctrl.git_sync.interval = max(0.5, float(args.interval))

        while True:
            time.sleep(0.5)
    except KeyboardInterrupt:
        daemon_log("[DAEMON] Stopping...")
    finally:
        ctrl.stop()
        release_single_instance(state_dir)


def run_cli(args):
    def cli_log(msg: str):
        ts = datetime.now().strftime("%H:%M:%S")
        print(f"[{ts}] {msg}", flush=True)

    ctrl = SyncController(cli_log)
    root_path = Path(args.dir).resolve()
    try:
        if args.mode == "host":
            ctrl.start_host(root_path, args.port, args.token, args.name)
        elif args.mode == "join":
            if not args.url:
                raise SystemExit("--url is required in --mode join")
            ctrl.start_join(root_path, args.url, args.token, args.name)
        elif args.mode == "git":
            ctrl.start_git(root_path, args.branch, args.name)
            if ctrl.git_sync:
                ctrl.git_sync.interval = max(0.5, float(args.interval))

        while True:
            time.sleep(0.5)
    except KeyboardInterrupt:
        cli_log("Stopping...")
    finally:
        ctrl.stop()


def main():
    default_shared = Path(__file__).resolve().parent / "shared_menu"
    if not default_shared.exists() and (Path(__file__).resolve().parent / ".git").exists():
        default_shared = Path(__file__).resolve().parent

    parser = argparse.ArgumentParser(description="NovaMenuSync - 2-way live menu sync")
    parser.add_argument("--cli", action="store_true", help="Run headless CLI watcher with stdout logs")
    parser.add_argument("--daemon", action="store_true", help="Run silently in background (no window, writes nova_sync.log)")
    parser.add_argument("--gui", action="store_true", help="Force open configuration GUI window")
    parser.add_argument("--install-startup", action="store_true", help="Register auto-start on boot and launch silent daemon")
    parser.add_argument("--no-start", action="store_true", help="With --install-startup, register startup without launching now")
    parser.add_argument("--mode", choices=["host", "join", "git"], default="git")
    parser.add_argument("--dir", default=str(default_shared), help="Folder to sync")
    parser.add_argument("--port", type=int, default=8765, help="Host HTTP listen port")
    parser.add_argument("--url", default="", help="Host URL when using --mode join")
    parser.add_argument("--token", default="nova-sync-room", help="Shared room secret token")
    parser.add_argument("--branch", default="main", help="Git branch when using --mode git")
    parser.add_argument("--name", default="Peer", help="Author label in sync logs/commits")
    parser.add_argument("--interval", type=float, default=1.0, help="Sync interval in seconds (default: 1.0)")
    args = parser.parse_args()

    if args.install_startup:
        install_startup(args)
    elif args.daemon:
        run_daemon(args)
    elif args.cli:
        run_cli(args)
    elif args.gui:
        launch_gui(Path(args.dir).resolve())
    else:
        cfg_path = get_config_path()
        if cfg_path.exists():
            try:
                cfg = json.loads(cfg_path.read_text(encoding="utf-8"))
                args.mode = cfg.get("mode", "git")
                args.dir = cfg.get("dir", args.dir)
                args.branch = cfg.get("branch", "main")
                args.name = cfg.get("name", args.name)
                args.interval = float(cfg.get("interval", 1.0))
                args.url = cfg.get("url", "")
                args.token = cfg.get("token", args.token)
                run_daemon(args)
                return
            except Exception:
                pass
        launch_gui(Path(args.dir).resolve())


if __name__ == "__main__":
    main()
