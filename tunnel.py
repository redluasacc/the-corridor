import subprocess
import re
import json
import os
import time
import base64
import sys
import threading
import requests
from dotenv import load_dotenv

load_dotenv()

GITHUB_TOKEN = os.getenv("GITHUB_TOKEN")
REPO = os.getenv("GITHUB_REPO")
BRANCH = os.getenv("GITHUB_BRANCH", "main")
SITE_JSON_PATH = os.getenv("SITE_JSON_PATH", "site.json")
LOCAL_PORT = int(os.getenv("LOCAL_PORT", "8765"))

HEADERS = {
    "Authorization": f"Bearer {GITHUB_TOKEN}",
    "Accept": "application/vnd.github+json",
    "X-GitHub-Api-Version": "2022-11-28",
}

URL_PATTERN = re.compile(r"https://[a-z0-9]+(?:\.app)?\.lhr\.(?:life|rocks)")


def get_file_sha(path):
    url = f"https://api.github.com/repos/{REPO}/contents/{path}"
    r = requests.get(url, headers=HEADERS, params={"ref": BRANCH})
    if r.status_code == 200:
        return r.json()["sha"]
    return None


def update_site_json(new_url):
    content = json.dumps({"url": new_url}, indent=2)
    encoded = base64.b64encode(content.encode()).decode()
    sha = get_file_sha(SITE_JSON_PATH)
    payload = {
        "message": f"Update tunnel URL: {new_url}",
        "content": encoded,
        "branch": BRANCH,
    }
    if sha:
        payload["sha"] = sha
    url = f"https://api.github.com/repos/{REPO}/contents/{SITE_JSON_PATH}"
    r = requests.put(url, headers=HEADERS, json=payload)
    if r.status_code in (200, 201):
        print(f"[ok] site.json updated -> {new_url}", flush=True)
    else:
        print(f"[x] Failed to update: {r.status_code} {r.text}", flush=True)


def run_tunnel():
    print(f"[*] Starting tunnel to localhost:{LOCAL_PORT} ...", flush=True)
    proc = subprocess.Popen(
        ["ssh", "-T",
         "-o", "StrictHostKeyChecking=no",
         "-o", "RequestTTY=no",
         "-o", "ServerAliveInterval=30",
         "-R", f"80:localhost:{LOCAL_PORT}",
         "nokey@localhost.run"],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        bufsize=1,
    )

    last_url = None
    for line in proc.stdout:
        print(line, end="", flush=True)
        m = URL_PATTERN.search(line)
        if m:
            url = m.group(0)
            if url != last_url:
                last_url = url
                print(f"\n[ok] Tunnel URL detected: {url}", flush=True)
                try:
                    update_site_json(url)
                except Exception as e:
                    print(f"[x] update crashed: {e}", flush=True)

    proc.wait()
    print(f"[!] Tunnel process exited (code {proc.returncode})", flush=True)
    return proc.returncode


def forward_output(proc, label):
    for line in proc.stdout:
        print(f"[{label}] {line}", end="", flush=True)


if __name__ == "__main__":
    if not GITHUB_TOKEN or not REPO:
        print("[!] Set GITHUB_TOKEN and GITHUB_REPO in .env or environment.", flush=True)

    # Start the relay server.
    server_proc = subprocess.Popen(
        [sys.executable, "server.py"],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        bufsize=1,
    )
    threading.Thread(target=forward_output, args=(server_proc, "server"), daemon=True).start()
    time.sleep(1)

    try:
        while True:
            try:
                run_tunnel()
            except KeyboardInterrupt:
                print("\n[!] Stopped by user.")
                break
            print("[!] Restarting tunnel in 5s...", flush=True)
            time.sleep(5)
    finally:
        try:
            server_proc.terminate()
            server_proc.wait(timeout=5)
        except Exception:
            server_proc.kill()