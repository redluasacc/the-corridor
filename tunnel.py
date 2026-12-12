"""Start the relay server and the free public tunnel on the phone.

Run:  termux-wake-lock   (once, keeps the phone awake)
      python tunnel.py

The server screen shows the status. The tunnel URL is written to
tunnel_url.txt and to site.json in your GitHub repo, so the web page always
finds the server.
"""

import base64
import json
import os
import re
import subprocess
import sys
import time

from dotenv import load_dotenv

load_dotenv()

GITHUB_TOKEN = os.getenv("GITHUB_TOKEN")
REPO = os.getenv("GITHUB_REPO")
BRANCH = os.getenv("GITHUB_BRANCH", "main")
SITE_JSON_PATH = os.getenv("SITE_JSON_PATH", "site.json")
LOCAL_PORT = int(os.getenv("LOCAL_PORT", "8765"))
TUNNEL_FILE = os.getenv("TUNNEL_URL_FILE", "tunnel_url.txt")
LOG_FILE = "tunnel.log"
# "cloudflared" is faster than "localhostrun". Set TUNNEL=localhostrun to
# switch back.
TUNNEL = os.getenv("TUNNEL", "cloudflared").strip().lower()

HEADERS = {
    "Authorization": f"Bearer {GITHUB_TOKEN}",
    "Accept": "application/vnd.github+json",
    "X-GitHub-Api-Version": "2022-11-28",
}

URL_PATTERN = re.compile(r"https://[a-z0-9][a-z0-9-]*\.trycloudflare\.com")
LHR_PATTERN = re.compile(r"https://[a-z0-9]+(?:\.app)?\.lhr\.(?:life|rocks)")

# pycurl is much lighter than requests, but it is optional: if it is not
# installed the script still works with urllib (standard library).
try:
    import pycurl
    HAVE_PYCURL = True
except Exception:
    HAVE_PYCURL = False
    import urllib.request
    import urllib.error


def log(msg):
    with open(LOG_FILE, "a") as f:
        f.write(f"[{time.strftime('%H:%M:%S')}] {msg}\n")


def http(method, url, payload=None):
    """Return (status, body_text). Uses pycurl when available."""
    body = json.dumps(payload).encode() if payload is not None else None
    headers = dict(HEADERS)
    if body is not None:
        headers["Content-Type"] = "application/json"

    if HAVE_PYCURL:
        buf = []

        def write(data):
            buf.append(data)

        c = pycurl.Curl()
        c.setopt(pycurl.URL, url)
        c.setopt(pycurl.CUSTOMREQUEST, method)
        c.setopt(pycurl.HTTPHEADER, [f"{k}: {v}" for k, v in headers.items()])
        c.setopt(pycurl.WRITEFUNCTION, write)
        c.setopt(pycurl.TIMEOUT, 15)
        c.setopt(pycurl.CONNECTTIMEOUT, 10)
        if body is not None:
            c.setopt(pycurl.POSTFIELDS, body)
        try:
            c.perform()
            status = c.getinfo(pycurl.RESPONSE_CODE)
        finally:
            c.close()
        return status, b"".join(buf).decode("utf-8", "replace")

    req = urllib.request.Request(url, data=body, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=15) as r:
            return r.status, r.read().decode("utf-8", "replace")
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode("utf-8", "replace")


def get_file_sha(path):
    status, text = http("GET", f"https://api.github.com/repos/{REPO}/contents/{path}?ref={BRANCH}")
    if status == 200:
        try:
            return json.loads(text).get("sha")
        except Exception:
            return None
    return None


def update_site_json(new_url):
    content = json.dumps({"url": new_url}, indent=2)
    payload = {
        "message": f"Update tunnel URL: {new_url}",
        "content": base64.b64encode(content.encode()).decode(),
        "branch": BRANCH,
    }
    sha = get_file_sha(SITE_JSON_PATH)
    if sha:
        payload["sha"] = sha
    status, text = http("PUT", f"https://api.github.com/repos/{REPO}/contents/{SITE_JSON_PATH}", payload)
    if status in (200, 201):
        log(f"site.json updated -> {new_url}")
    else:
        log(f"site.json update failed: {status} {text[:200]}")


def write_tunnel_url(url):
    try:
        with open(TUNNEL_FILE, "w") as f:
            f.write(url or "")
    except Exception as e:
        log(f"cannot write {TUNNEL_FILE}: {e}")


def tunnel_cmd(provider):
    if provider == "localhostrun":
        return (["ssh", "-T",
                 "-o", "StrictHostKeyChecking=no",
                 "-o", "UserKnownHostsFile=/dev/null",
                 "-o", "RequestTTY=no",
                 "-o", "ExitOnForwardFailure=yes",
                 "-o", "TCPKeepAlive=yes",
                 "-o", "ServerAliveInterval=15",
                 "-o", "ServerAliveCountMax=3",
                 "-R", f"80:localhost:{LOCAL_PORT}",
                 "nokey@localhost.run"], LHR_PATTERN)
    # Cloudflare quick tunnel: free, no account, real edge network.
    return (["cloudflared", "tunnel", "--url", f"http://localhost:{LOCAL_PORT}",
             "--no-autoupdate", "--protocol", "http2"], URL_PATTERN)


PROVIDER = TUNNEL


def run_tunnel():
    global PROVIDER
    write_tunnel_url("")
    provider = PROVIDER
    cmd, pattern = tunnel_cmd(provider)
    log(f"starting tunnel provider={provider}")
    try:
        proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                text=True, bufsize=1)
    except FileNotFoundError:
        if provider == "cloudflared":
            log("cloudflared not found, falling back to localhostrun")
            cmd, pattern = tunnel_cmd("localhostrun")
            proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                    text=True, bufsize=1)
        else:
            raise

    last_url = None
    for line in proc.stdout:
        m = pattern.search(line)
        if m:
            url = m.group(0)
            if url != last_url:
                last_url = url
                write_tunnel_url(url)
                log(f"tunnel url {url}")
                try:
                    update_site_json(url)
                except Exception as e:
                    log(f"update crashed: {e}")
        elif line.strip():
            log(f"ssh: {line.strip()}")

    proc.wait()
    write_tunnel_url("")
    log(f"tunnel exited (code {proc.returncode})")
    return last_url


if __name__ == "__main__":
    if not GITHUB_TOKEN or not REPO:
        log("set GITHUB_TOKEN and GITHUB_REPO in .env to auto-update site.json")

    # The server owns the screen, so let it write to this same terminal.
    server_proc = subprocess.Popen([sys.executable, "server.py"])
    time.sleep(1)
    if server_proc.poll() is not None:
        print("server.py stopped. Is the port already in use?")
        sys.exit(1)

    try:
        quick_fails = 0
        while True:
            t0 = time.time()
            try:
                url = run_tunnel()
            except KeyboardInterrupt:
                break
            quick_fails = quick_fails + 1 if (not url and time.time() - t0 < 20) else 0
            if quick_fails >= 2 and PROVIDER == "cloudflared":
                log("cloudflared is not working here, using localhostrun for now")
                PROVIDER = "localhostrun"
                quick_fails = 0
            time.sleep(3)
    except KeyboardInterrupt:
        pass
    finally:
        try:
            server_proc.terminate()
            server_proc.wait(timeout=5)
        except Exception:
            server_proc.kill()
