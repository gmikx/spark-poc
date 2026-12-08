"""Bramka logowania do paneli administracyjnych (nginx auth_request).

Logowanie formularzem (/admin/login): login i hasło z LDAP-a, po sukcesie losowy identyfikator sesji w ciasteczku (HttpOnly),
a sama sesja siedzi w pamięci serwera. Basic auth celowo nie jest używane, bo przeglądarka nie potrafi się z niego wylogować.
Wylogowanie (/admin/logout) usuwa sesję z serwera, więc skopiowany wcześniej identyfikator przestaje działać natychmiast.
Dostęp mają tylko administratorzy: konta z HUB_ADMINS albo członkowie grupy ADMIN_GROUP na serwerze (plik group hosta,
czytany przy każdym żądaniu, więc usermod -aG działa bez restartu; usunięcie z grupy działa od razu).
/_auth (dla nginx auth_request) zwraca X-WEBAUTH-USER (Grafana loguje się z tego nagłówka) albo 401 bez WWW-Authenticate.
"""
import html
import os
import secrets
import ssl
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

from ldap3 import Connection, Server, Tls
from ldap3.utils.conv import escape_filter_chars

LDAP_URI = urlparse(os.environ["LDAP_URI"])
USE_SSL = LDAP_URI.scheme == "ldaps"
PORT = LDAP_URI.port or (636 if USE_SSL else 389)
SEARCH_BASE = os.environ.get("LDAP_USER_SEARCH_BASE") or f"ou=people,{os.environ['LDAP_BASE_DN']}"
BIND_DN = os.environ.get("LDAP_BIND_DN") or None
BIND_PW = os.environ.get("LDAP_BIND_PASSWORD") or None
VERIFY = os.environ.get("LDAP_TLS_REQCERT", "demand") not in ("allow", "never")
GROUP_FILE = os.environ.get("ACCESS_GROUP_FILE", "/host-etc/group")
ADMIN_GROUP = os.environ.get("ADMIN_GROUP", "sparkadmins")
STATIC_ADMINS = {a.strip() for a in os.environ.get("HUB_ADMINS", "").split(",") if a.strip()}
MAX_FAILS, WINDOW = 5, 300
COOKIE = "spark_admin"
SESSION_TTL = int(os.environ.get("ADMIN_SESSION_TTL", "28800"))
MAX_SESSIONS = 2000

fails = {}
# sesje tylko w pamięci: restart admin-auth wylogowuje wszystkich. Klucz to losowy identyfikator z ciasteczka
sessions = {}


def log(msg):
    print(time.strftime("%Y-%m-%dT%H:%M:%S"), msg, flush=True)


def admins():
    members = set()
    try:
        with open(GROUP_FILE) as f:
            for line in f:
                p = line.rstrip("\n").split(":")
                if len(p) >= 4 and p[0] == ADMIN_GROUP:
                    members = {m.strip() for m in p[3].split(",") if m.strip()}
    except OSError:
        pass
    return STATIC_ADMINS | members


def server():
    tls = Tls(validate=ssl.CERT_REQUIRED if VERIFY else ssl.CERT_NONE) if USE_SSL else None
    return Server(LDAP_URI.hostname, port=PORT, use_ssl=USE_SSL, tls=tls, connect_timeout=8)


def ldap_ok(login, password):
    conn = Connection(server(), user=BIND_DN, password=BIND_PW if BIND_DN else None, auto_bind=True, receive_timeout=10)
    conn.search(SEARCH_BASE, f"(uid={escape_filter_chars(login)})", attributes=["uid"])
    if len(conn.entries) != 1:
        return False
    dn = conn.entries[0].entry_dn
    conn.unbind()
    try:
        return Connection(server(), user=dn, password=password, auto_bind=True, receive_timeout=10).bound
    except Exception:
        return False


def cookie_value(cookie_header):
    for part in (cookie_header or "").split(";"):
        name, _, value = part.strip().partition("=")
        if name == COOKIE:
            return value
    return ""


def new_session(login):
    now = time.time()
    for sid in [k for k, (_, exp) in sessions.items() if exp < now]:
        del sessions[sid]
    if len(sessions) >= MAX_SESSIONS:
        del sessions[min(sessions, key=lambda k: sessions[k][1])]
    sid = secrets.token_urlsafe(32)
    sessions[sid] = (login, now + SESSION_TTL)
    return sid


def session_user(cookie_header):
    """Login z ważnej sesji serwera. None, gdy sesji nie ma (nigdy nie istniała, wygasła lub wylogowano) albo konto przestało być adminem."""
    sid = cookie_value(cookie_header)
    entry = sessions.get(sid)
    if not entry:
        return None
    login, expires = entry
    if expires < time.time():
        sessions.pop(sid, None)
        return None
    return login if login in admins() else None


def end_session(cookie_header):
    sessions.pop(cookie_value(cookie_header), None)


def safe_next(target):
    """Dozwolone tylko przekierowania wewnątrz /admin/ (bez //, .., znaków sterujących)."""
    if target.startswith("/admin/") and "//" not in target and ".." not in target and "\\" not in target and all(c >= " " for c in target):
        return target
    return "/admin/"


PAGE = """<!doctype html><html lang="pl"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Panel administracyjny</title><style>
body{{font-family:system-ui,sans-serif;background:#f4f5f7;display:flex;min-height:100vh;align-items:center;justify-content:center;margin:0}}
form{{background:#fff;padding:2rem;border-radius:8px;box-shadow:0 2px 12px #0002;width:300px}}
h1{{font-size:1.2rem;margin:0 0 1rem}}label{{display:block;margin:.8rem 0 .2rem;font-size:.9rem}}
input{{width:100%;box-sizing:border-box;padding:.5rem;font-size:1rem}}button{{margin-top:1.2rem;width:100%;padding:.6rem;font-size:1rem;cursor:pointer}}
.err{{color:#b00020;margin:0 0 .8rem;font-size:.9rem}}</style></head><body>
<form method="post" action="/admin/login"><h1>Panel administracyjny</h1>{error}
<input type="hidden" name="next" value="{next}">
<label for="login">Login</label><input id="login" name="login" autocomplete="username" autofocus required>
<label for="password">Hasło</label><input id="password" name="password" type="password" autocomplete="current-password" required>
<button type="submit">Zaloguj</button></form></body></html>"""


class Handler(BaseHTTPRequestHandler):
    def reply(self, code, headers=(), body=b""):
        self.send_response(code)
        for k, v in headers:
            self.send_header(k, v)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        if body:
            self.wfile.write(body)

    def cookie_header(self, value, max_age):
        secure = "; Secure" if self.headers.get("X-Forwarded-Proto") == "https" else ""
        return ("Set-Cookie", f"{COOKIE}={value}; Path=/admin/; HttpOnly; SameSite=Lax; Max-Age={max_age}{secure}")

    def form(self, target, error="", code=200):
        page = PAGE.format(next=html.escape(target, quote=True), error=f'<p class="err">{html.escape(error)}</p>' if error else "")
        self.reply(code, [("Content-Type", "text/html; charset=utf-8")], page.encode())

    def do_GET(self):
        url = urlparse(self.path)
        if url.path == "/_auth":
            login = session_user(self.headers.get("Cookie"))
            return self.reply(200, [("X-WEBAUTH-USER", login)]) if login else self.reply(401)
        if url.path == "/admin/logout":
            end_session(self.headers.get("Cookie"))
            return self.reply(303, [self.cookie_header("", 0), ("Location", "/admin/login")])
        if url.path == "/admin/login":
            target = safe_next(parse_qs(url.query).get("next", ["/admin/"])[0])
            if session_user(self.headers.get("Cookie")):
                return self.reply(303, [("Location", target)])
            return self.form(target)
        self.reply(404)

    def do_POST(self):
        if urlparse(self.path).path != "/admin/login":
            return self.reply(404)
        ip = self.headers.get("X-Real-IP", self.client_address[0])
        try:
            length = min(int(self.headers.get("Content-Length", "0")), 4096)
        except ValueError:
            length = 0
        data = parse_qs(self.rfile.read(length).decode("utf-8", "replace"))
        login = data.get("login", [""])[0].strip()
        password = data.get("password", [""])[0]
        target = safe_next(data.get("next", ["/admin/"])[0])
        if not login or not password:
            return self.form(target, "Podaj login i hasło.", 400)
        key = (ip, login)
        now = time.time()
        recent = [t for t in fails.get(key, []) if now - t < WINDOW]
        if len(recent) >= MAX_FAILS:
            log(f"BLOKADA {login} z {ip}: za duzo nieudanych prob")
            return self.form(target, "Zbyt wiele nieudanych prób. Spróbuj za kilka minut.", 403)
        if login not in admins():
            fails[key] = recent + [now]
            log(f"ODMOWA {login} z {ip}: nie jest administratorem")
            return self.form(target, "To konto nie ma dostępu do panelu.", 403)
        try:
            ok = ldap_ok(login, password)
        except Exception as e:
            log(f"BLAD LDAP: {type(e).__name__}: {e}")
            return self.form(target, "Serwer LDAP jest niedostępny. Spróbuj za chwilę.", 503)
        if not ok:
            fails[key] = recent + [now]
            log(f"BLEDNE HASLO {login} z {ip}")
            return self.form(target, "Błędny login lub hasło.", 401)
        fails.pop(key, None)
        log(f"OK {login} z {ip}")
        self.reply(303, [self.cookie_header(new_session(login), SESSION_TTL), ("Location", target)])

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", 8080), Handler).serve_forever()
