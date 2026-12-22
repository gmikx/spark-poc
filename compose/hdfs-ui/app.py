"""ui-proxy: interfejs WWW NameNode'a dla administratorów przy hadoop.http.authentication.type=kerberos (tylko odczyt).

NameNode wymaga SPNEGO na całym porcie WWW, a przeglądarka administratora nie ma biletu. Ten serwis:
  - przyjmuje żądania wyłącznie od nginx (adres w UI_ALLOW_FROM), który po auth_request do admin-auth ustawia X-WEBAUTH-USER;
  - uwierzytelnia się w NameNode jako hdfsui/ui-proxy (keytab tylko w tym kontenerze), a tożsamość administratora przekazuje przez doas=<login>
    (proxy user w NameNode: hadoop.proxyuser._hdfsui.hosts = adres tego kontenera, .users = lista administratorów, nigdy "*");
  - przepuszcza tylko GET/HEAD i tylko ścieżki interfejsu: strony statyczne, /jmx z wybranymi MBeanami i WebHDFS w trybie odczytu
    (LISTSTATUS, GETFILESTATUS, GETCONTENTSUMMARY...) bez OPEN, więc nie pobiera zawartości plików; resztę (/conf, /logs, /stacks, PUT, DELETE) odrzuca.
Nie ma uprawnień superużytkownika ani nie podszywa się pod studentów (lista UI_USERS to konta administratorów).
"""
import ipaddress
import os
import re
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qsl, urlencode, urlparse

import requests
from requests_kerberos import OPTIONAL, HTTPKerberosAuth

NAMENODE = os.environ.get("UI_NAMENODE", "http://namenode:9870")
KEYTAB = os.environ.get("UI_KEYTAB", "/etc/secrets/ui.keytab")
PRINCIPAL = os.environ.get("UI_PRINCIPAL", "hdfsui/ui-proxy")
ALLOW_FROM = [ipaddress.ip_network(a.strip()) for a in os.environ.get("UI_ALLOW_FROM", "10.78.0.2").split(",") if a.strip()]
USERS = {u.strip() for u in os.environ.get("UI_USERS", "").split(",") if u.strip()}
SUPERUSER = os.environ.get("HDFS_ADMIN_USER", "")
BIND = os.environ.get("UI_BIND", "0.0.0.0")
LOGIN_RE = re.compile(r"^[a-z0-9][.a-z0-9_-]*$")
CCACHE = "FILE:/tmp/ui.cc"

# ścieżki interfejsu NameNode (strony i skrypty), bez /conf, /logs, /stacks, /logLevel, /fsck, /getimage
STATIC_RE = re.compile(r"^/(|index\.html|dfshealth\.html|dfshealth\.js|explorer\.html|explorer\.js|dfs-dust\.js|moment\.min\.js|favicon\.ico|startupProgress|static/[A-Za-z0-9_./-]+)$")
JMX_QRY_RE = re.compile(r"^(Hadoop:service=NameNode,name=[A-Za-z0-9]+|java\.lang:type=Memory)$")
WEBHDFS_RE = re.compile(r"^/webhdfs/v1(/[^?]*)?$")
WEBHDFS_OPS = {"LISTSTATUS", "LISTSTATUS_BATCH", "GETFILESTATUS", "GETCONTENTSUMMARY", "GETHOMEDIRECTORY", "GETACLSTATUS"}
WEBHDFS_PARAMS = {"op", "startAfter", "length"}
HOP = {"connection", "keep-alive", "transfer-encoding", "te", "trailer", "upgrade", "proxy-authenticate", "proxy-authorization", "set-cookie", "content-length", "server", "date"}


def log(msg):
    print(time.strftime("%Y-%m-%dT%H:%M:%S"), msg, flush=True)


_kinit_lock = threading.Lock()
_kinit_at = 0.0


def kinit(force=False):
    """Bilet hdfsui/ui-proxy z keytabu (odnawiany co 30 min i po błędzie uwierzytelnienia)."""
    global _kinit_at
    with _kinit_lock:
        if not force and time.time() - _kinit_at < 1800:
            return
        r = subprocess.run(["kinit", "-kt", KEYTAB, PRINCIPAL], env={**os.environ, "KRB5CCNAME": CCACHE}, capture_output=True, text=True)
        if r.returncode != 0:
            raise RuntimeError("kinit: " + r.stderr.strip())
        _kinit_at = time.time()


def check(path, query):
    """(ścieżka, lista parametrów) przekazywane do NameNode'a albo (None, powód)."""
    if STATIC_RE.match(path):
        return path, []
    if path == "/jmx":
        qry = dict(query).get("qry", "")
        return (path, [("qry", qry)]) if JMX_QRY_RE.match(qry) else (None, "jmx: niedozwolony qry")
    if WEBHDFS_RE.match(path):
        if ".." in path.split("/"):
            return None, "webhdfs: niedozwolona sciezka"
        params = [(k, v) for k, v in query if k in WEBHDFS_PARAMS]
        op = dict(params).get("op", "").upper()
        if op not in WEBHDFS_OPS:
            return None, f"webhdfs: operacja {op or '-'} niedozwolona (tylko odczyt metadanych)"
        return path, params
    return None, "sciezka poza interfejsem NameNode"


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def reply(self, code, body=b"", headers=()):
        self.send_response(code)
        for k, v in headers:
            self.send_header(k, v)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        if body and self.command != "HEAD":
            self.wfile.write(body)

    def deny(self, code, why, user="-"):
        log(f"ODMOWA {code} user={user} {self.command} {self.path.split('?')[0]}: {why}")
        self.reply(code, (why + "\n").encode(), [("Content-Type", "text/plain; charset=utf-8")])

    def handle_any(self):
        if not any(ipaddress.ip_address(self.client_address[0]) in net for net in ALLOW_FROM):
            return self.deny(403, "zrodlo niedozwolone")
        user = self.headers.get("X-WEBAUTH-USER", "")
        if self.command not in ("GET", "HEAD"):
            return self.deny(405, "tylko GET i HEAD", user)
        if not LOGIN_RE.match(user) or user not in USERS or user == SUPERUSER:
            return self.deny(403, "brak uprawnien do podgladu (konto spoza listy administratorow)", user)
        url = urlparse(self.path)
        path, params = check(url.path, parse_qsl(url.query, keep_blank_values=True))
        if path is None:
            return self.deny(403, params, user)
        if path.startswith("/webhdfs/"):
            params = params + [("doas", user)]
        # w pozostałych ścieżkach NameNode nie obsługuje doas (strony i /jmx), widać je jako konto usługi
        target = NAMENODE + path + ("?" + urlencode(params) if params else "")
        try:
            kinit()
            r = self.fetch(target)
            if r.status_code == 401:
                kinit(force=True)
                r = self.fetch(target)
        except Exception as e:
            return self.deny(502, f"NameNode niedostepny: {type(e).__name__}", user)
        log(f"OK user={user} {self.command} {path} -> {r.status_code}")
        headers = [(k, v) for k, v in r.headers.items() if k.lower() not in HOP]
        self.reply(r.status_code, r.content, headers)

    def fetch(self, target):
        # nowa sesja na żądanie: nie współdzielimy ciasteczek hadoop.auth między administratorami
        s = requests.Session()
        s.trust_env = False
        return s.get(target, auth=HTTPKerberosAuth(mutual_authentication=OPTIONAL), allow_redirects=False, timeout=30,
                     headers={"Accept-Encoding": "identity"})

    do_GET = do_HEAD = do_POST = do_PUT = do_DELETE = do_PATCH = do_OPTIONS = handle_any

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    if not USERS:
        sys.exit("UI_USERS puste: nie ma kogo wpuszczac")
    os.environ["KRB5CCNAME"] = CCACHE
    ThreadingHTTPServer((BIND, 8080), Handler).serve_forever()
