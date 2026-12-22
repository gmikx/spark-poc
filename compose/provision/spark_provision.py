"""Wspólna logika zakładania kont użytkownika w bazach i pliku z danymi połączeń.

Używana przez hub (hook przed startem sesji) i bramkę SSH (przy logowaniu), dzięki czemu
użytkownik dostaje te same dane dostępowe niezależnie od tego, którędy wszedł.
"""
import contextlib
import ctypes
import fcntl
import hashlib
import hmac
import json
import os
import shutil
import re
import subprocess
import tempfile
import threading
import time


def group_members(group_file, group_name):
    """Członkowie grupy z pliku w formacie /etc/group (puste, gdy pliku lub grupy brak)."""
    try:
        with open(group_file) as f:
            for line in f:
                parts = line.rstrip("\n").split(":")
                if len(parts) >= 4 and parts[0] == group_name:
                    return {m.strip() for m in parts[3].split(",") if m.strip()}
    except OSError:
        pass
    return set()


def role_name(login):
    return "u" + re.sub(r"[^a-z0-9_]", "_", login)


def cassandra_credentials(login):
    role = role_name(login)
    secret = os.environ["CASSANDRA_PASSWORD_SECRET"].encode()
    return role, hmac.new(secret, role.encode(), hashlib.sha256).hexdigest()[:32]


def neo4j_credentials(login):
    """Własne konto Neo4j studenta: ta sama nazwa co rola Cassandry, hasło wyliczane z sekretu (nie z hasła administratora)."""
    role = role_name(login)
    secret = os.environ["CASSANDRA_PASSWORD_SECRET"].encode()
    return role, hmac.new(secret, ("neo4j:" + role).encode(), hashlib.sha256).hexdigest()[:32]


def ensure_neo4j_account(login):
    """Konto Neo4j u<login> z wyliczonym hasłem; przywraca hasło, jeśli ktoś je zmienił (idempotentnie).

    Neo4j Community nie ma ról ani uprawnień: każde konto ma pełne prawa (także do zmiany haseł innych), więc to nie jest izolacja.
    Chroni przed przypadkowym zepsuciem wspólnego konta: zmiana hasła własnego konta psuje je tylko jego właścicielowi
    i naprawia się przy następnym logowaniu. Hasło administratora (`neo4j`) zna tylko hub i bramka, studenci go nie dostają.
    """
    from neo4j import GraphDatabase
    from neo4j.exceptions import AuthError, ClientError

    role, password = neo4j_credentials(login)
    uri = os.environ.get("NEO4J_URI", "bolt://neo4j:7687")
    try:
        with GraphDatabase.driver(uri, auth=(role, password)) as driver:
            if driver.verify_authentication():  # przy złym haśle zwraca False (nie rzuca wyjątku)
                return role, password
    except AuthError:
        pass
    with GraphDatabase.driver(uri, auth=("neo4j", os.environ["NEO4J_PASSWORD"])) as admin:
        admin.execute_query(
            f"CREATE USER `{role}` IF NOT EXISTS SET PASSWORD $p CHANGE NOT REQUIRED", p=password, database_="system"
        )
        try:
            admin.execute_query(f"ALTER USER `{role}` SET PASSWORD $p CHANGE NOT REQUIRED", p=password, database_="system")
        except ClientError as e:
            # świeżo utworzone konto ma już to hasło, a Neo4j odrzuca ustawienie takiego samego
            if "same" not in str(e).lower():
                raise
    return role, password


_CASSANDRA_LOCK = threading.Lock()  # zmiany schematu i ról po kolei: równoległe potrafią rozjechać schemat Cassandry
_KRB_CC_LOCK = threading.Lock()


def ensure_cassandra_account(login):
    """Rola i keyspace o nazwie u<login>, z uprawnieniami tylko do własnego keyspace'u (idempotentnie)."""
    from cassandra.auth import PlainTextAuthProvider
    from cassandra.cluster import EXEC_PROFILE_DEFAULT, Cluster, ExecutionProfile
    from cassandra.policies import RoundRobinPolicy

    role, password = cassandra_credentials(login)
    with _CASSANDRA_LOCK:
        # protokół i politykę równoważenia podajemy wprost, bo inaczej sterownik loguje ostrzeżenia przy każdym połączeniu
        cluster = Cluster(
            [os.environ["CASSANDRA_HOST"]],
            protocol_version=5,
            execution_profiles={EXEC_PROFILE_DEFAULT: ExecutionProfile(load_balancing_policy=RoundRobinPolicy(), request_timeout=60)},
            auth_provider=PlainTextAuthProvider(
                os.environ["CASSANDRA_ADMIN_USER"], os.environ["CASSANDRA_ADMIN_PASSWORD"]
            ),
        )
        try:
            session = cluster.connect()
            session.execute(
                f"CREATE ROLE IF NOT EXISTS \"{role}\" WITH PASSWORD = '{password}' AND LOGIN = true"
            )
            session.execute(
                f"CREATE KEYSPACE IF NOT EXISTS \"{role}\" WITH replication = "
                "{'class': 'SimpleStrategy', 'replication_factor': 1}"
            )
            session.execute(f"GRANT ALL PERMISSIONS ON KEYSPACE \"{role}\" TO \"{role}\"")
        finally:
            cluster.shutdown()
    return role, password


# --- Kerberos (compose.kerberos.yaml). Aktywny tylko, gdy nakładka ustawiła KRB_REALM i zamontowała keytab administracyjny huba/bramki.
# Principal studenta = login, keytab w ~/.config/spark/krb5.keytab (0400, właściciel = student). Hub i bramka SSH mają keytab kprov/*
# (kadmin: tylko zakładanie i przekluczanie principali bez instancji, czyli kont studentów) i hdfsadm/* (superużytkownik HDFS przez SPNEGO).

KRB_ADMIN_KEYTAB = os.environ.get("KRB_ADMIN_KEYTAB") or "/etc/secrets/krb/admin.keytab"
LOGIN_RE = re.compile(r"^[a-z0-9][.a-z0-9_-]*$")


def _mkdirs_private(home, *parts):
    """Tworzy kolejne katalogi (0700) pod home; wołać wewnątrz as_user."""
    d = home
    for part in parts:
        d = os.path.join(d, part)
        if not os.path.isdir(d):
            os.mkdir(d, 0o700)
    return d


def krb_enabled():
    return bool(os.environ.get("KRB_REALM")) and os.path.exists(KRB_ADMIN_KEYTAB)


@contextlib.contextmanager
def as_user(uid, gid):
    """Operacje na plikach w katalogu domowym studenta z jego uprawnieniami (fsuid/fsgid, tylko ten wątek), nie roota.
    Student kontroluje strukturę swojego katalogu (dowiązania symboliczne), a root podążający za nimi nadpisałby pliki huba i innych kont."""
    if os.geteuid() != 0:  # bez uprawnień roota nie ma czego ograniczać
        yield
        return
    libc = ctypes.CDLL(None, use_errno=True)
    old_uid, old_gid = libc.setfsuid(uid), libc.setfsgid(gid)
    if libc.setfsuid(-1) != uid or libc.setfsgid(-1) != gid:
        libc.setfsuid(old_uid)
        libc.setfsgid(old_gid)
        raise OSError("nie mozna przelaczyc fsuid/fsgid (brak CAP_SETUID?)")
    try:
        yield
    finally:
        libc.setfsuid(old_uid)
        libc.setfsgid(old_gid)


def _run(cmd, env=None, timeout=25, user=None):
    """subprocess z limitem czasu; user=(uid, gid) uruchamia proces jako ten użytkownik (bez grup dodatkowych)."""
    extra = {"user": user[0], "group": user[1], "extra_groups": []} if user else {}
    return subprocess.run(cmd, env={"PATH": os.environ.get("PATH", "/usr/bin:/bin"), **(env or {})},
                          capture_output=True, text=True, timeout=timeout, **extra)


def _kadmin(query):
    r = _run(["kadmin", "-p", "kprov/" + os.environ.get("KRB_ADMIN_NAME", "hub"), "-k", "-t", KRB_ADMIN_KEYTAB, "-q", query],
             env={"KRB5_CONFIG": os.environ.get("KRB5_CONFIG", "/etc/krb5/krb5.conf")})
    return r.returncode, (r.stdout + r.stderr)


def _keytab_state(keytab, login, uid, gid):
    """'ok' (keytab działa), 'bad' (brak, uszkodzony albo klucz nieaktualny) lub 'down' (KDC nieosiągalny, nie wiadomo)."""
    with as_user(uid, gid):
        if not os.path.isfile(keytab) or os.path.islink(keytab):
            return "bad"
    r = _run(["kinit", "-kt", keytab, login], env={"KRB5CCNAME": "MEMORY:check", "KRB5_CONFIG": os.environ.get("KRB5_CONFIG", "/etc/krb5/krb5.conf")},
             user=(uid, gid))
    if r.returncode == 0:
        return "ok"
    err = r.stderr
    if any(m in err for m in ("Cannot contact", "Cannot resolve", "timeout", "Connection refused")):
        return "down"
    return "bad"


def ensure_krb_principal(login, home, uid, gid):
    """Principal o nazwie loginu i działający keytab studenta (idempotentnie: istniejący i sprawny keytab zostaje, bez przekluczania).
    Zwraca ścieżkę keytabu albo None, gdy Kerberos jest wyłączony. Błędy (np. KDC wyłączony) to wyjątki; wołający loguje je i idzie dalej."""
    if not krb_enabled():
        return None
    if not LOGIN_RE.fullmatch(login):
        raise ValueError(f"login {login!r} nie nadaje sie na principal")
    if login == os.environ.get("HDFS_ADMIN_USER"):
        raise ValueError("login rowny HDFS_ADMIN_USER mapowalby sie na superuzytkownika HDFS")
    cfg = os.path.join(home, ".config", "spark")
    keytab = os.path.join(cfg, "krb5.keytab")
    with as_user(uid, gid):
        _mkdirs_private(home, ".config", "spark")
        lock = os.open(os.path.join(cfg, ".krb.lock"), os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    try:
        for _ in range(40):  # student może trzymać blokadę na swoim pliku: czekamy najwyżej 10 s, potem rezygnujemy
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                time.sleep(0.25)
        else:
            raise RuntimeError("blokada keytabu zajeta")
        state = _keytab_state(keytab, login, uid, gid)
        if state != "bad":
            if state == "down":
                raise RuntimeError("KDC niedostepny, nie sprawdzono keytabu")
            return keytab
        rc, out = _kadmin(f"getprinc {login}")
        if f"Principal: {login}@" not in out:
            rc, out = _kadmin(f"addprinc -randkey {login}")
            if rc != 0 and "already exists" not in out:
                raise RuntimeError("kadmin addprinc: " + out.strip().splitlines()[-1])
        with tempfile.TemporaryDirectory() as tmp:
            tmp_kt = os.path.join(tmp, "kt")
            rc, out = _kadmin(f"ktadd -k {tmp_kt} {login}")
            if rc != 0 or not os.path.exists(tmp_kt):
                raise RuntimeError("kadmin ktadd: " + out.strip().splitlines()[-1])
            with open(tmp_kt, "rb") as f:
                data = f.read()
        with as_user(uid, gid):
            new = keytab + ".new"
            with contextlib.suppress(FileNotFoundError):
                os.unlink(new)
            fd = os.open(new, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o400)
            with os.fdopen(fd, "wb") as f:
                f.write(data)
            os.replace(new, keytab)
        return keytab
    finally:
        os.close(lock)


def _hdfs_admin_ccache(tmp):
    cc = os.path.join(tmp, "cc")
    r = _run(["kinit", "-kt", KRB_ADMIN_KEYTAB, "hdfsadm/" + os.environ.get("KRB_ADMIN_NAME", "hub")],
             env={"KRB5CCNAME": "FILE:" + cc, "KRB5_CONFIG": os.environ.get("KRB5_CONFIG", "/etc/krb5/krb5.conf")})
    if r.returncode != 0:
        raise RuntimeError("kinit hdfsadm: " + r.stderr.strip())
    return cc


_KRB_CC = {}  # bilet hdfsadm/* w prywatnym katalogu (tylko root w kontenerze huba/bramki), odnawiany co godzinę


def _hdfs_admin_cache():
    with _KRB_CC_LOCK:
        if not _KRB_CC or time.time() - _KRB_CC["at"] > 3600:
            d = _KRB_CC.get("dir") or tempfile.mkdtemp(prefix="krbcc-")
            _KRB_CC.update(dir=d, cc=_hdfs_admin_ccache(d), at=time.time())
        return _KRB_CC["cc"]


def _webhdfs(op, path, **params):
    """Wywołanie WebHDFS jako superużytkownik (jego nazwa jest tajna, zna ją tylko hub i bramka)."""
    import urllib.parse
    import urllib.request

    method = "GET" if op in ("GETFILESTATUS",) else "PUT"
    if krb_enabled():
        # Kerberos: tożsamość daje bilet hdfsadm/* (SPNEGO), parametr user.name jest ignorowany
        query = urllib.parse.urlencode({"op": op, **params})
        url = f"{os.environ['HDFS_WEBHDFS']}/webhdfs/v1{urllib.parse.quote(path)}?{query}"
        cc = _hdfs_admin_cache()
        r = _run(["curl", "-sS", "--fail-with-body", "--negotiate", "-u", ":", "-X", method, "--max-time", "20", url],
                 env={"KRB5CCNAME": "FILE:" + cc, "KRB5_CONFIG": os.environ.get("KRB5_CONFIG", "/etc/krb5/krb5.conf")})
        if r.returncode != 0:
            raise RuntimeError(f"WebHDFS {op} {path}: {(r.stdout + r.stderr).strip()[:300]}")
        return r.stdout.encode()
    query = urllib.parse.urlencode({"op": op, "user.name": os.environ["HDFS_ADMIN_USER"], **params})
    url = f"{os.environ['HDFS_WEBHDFS']}/webhdfs/v1{urllib.parse.quote(path)}?{query}"
    with urllib.request.urlopen(urllib.request.Request(url, method=method), timeout=20) as r:
        return r.read()


def ensure_hdfs_home(login):
    """Katalog /user/<login> (właściciel: użytkownik) oraz katalogi wspólne. Idempotentne; bez HDFS nic nie robi."""
    if not os.environ.get("HDFS_WEBHDFS"):
        return None
    for path, mode in (("/user", "755"), ("/tmp", "1777"), ("/warehouse", "1777"), ("/shared", "755")):
        _webhdfs("MKDIRS", path, permission=mode)
        _webhdfs("SETPERMISSION", path, permission=mode)
    home = "/user/" + login
    _webhdfs("MKDIRS", home, permission="755")
    _webhdfs("SETOWNER", home, owner=login, group=login)
    return home


def connection_info(login):
    role, password = cassandra_credentials(login)
    return {
        "cassandra": {
            "hosts": [os.environ.get("CASSANDRA_HOST", "cassandra")],
            "port": 9042,
            "user": role,
            "password": password,
            "keyspace": role,
        },
        "neo4j": {
            "uri": os.environ.get("NEO4J_URI", "bolt://neo4j:7687"),
            "user": neo4j_credentials(login)[0],
            "password": neo4j_credentials(login)[1],
            "graph_prefix": role + "_",
        },
        "hdfs": {"namenode": "hdfs://namenode:8020", "webhdfs": "http://httpfs:14000" if krb_enabled() else "http://namenode:9870", "home": "/user/" + login}
        if os.environ.get("HDFS_WEBHDFS") else None,
        "note": "Dane dla skryptów uruchamianych w kontenerach i na bramce SSH. Neo4j ma Twoje własne konto, ale baza jest wspólna "
        "(Community nie ma ról): nazwy grafów projekcji GDS i etykiety zaczynaj od graph_prefix.",
    }


def write_connection_file(home, uid, gid, login):
    """Zapisuje ~/.config/spark/connection.json (prawa 600) z danymi dostępu do Cassandry i Neo4j.
    Zapis z uprawnieniami studenta (as_user): dowiązania symboliczne w jego katalogu nie pozwolą nadpisać cudzych plików."""
    info = connection_info(login)
    with as_user(uid, gid):
        target_dir = _mkdirs_private(home, ".config", "spark")
        path = os.path.join(target_dir, "connection.json")
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW, 0o600)
        with os.fdopen(fd, "w") as f:
            json.dump(info, f, indent=2)
            f.write("\n")
    return path


def ensure_examples(home, uid, gid, src="/opt/spark-examples"):
    """Przywraca przykładowe notebooki w ~/przyklady do wersji z obrazu. Katalog zarządzamy my, więc zmiany studenta w tych
    plikach nie są zachowywane; kopiujemy tylko pliki, które się różnią (nie ruszamy daty niezmienionych). Cudzych plików nie usuwamy."""
    import filecmp

    if not os.path.isdir(src):
        return None
    dst = os.path.join(home, "przyklady")
    with as_user(uid, gid):  # uprawnienia studenta: dowiązania w jego katalogu nie pozwolą nadpisać cudzych plików
        os.makedirs(dst, exist_ok=True)
        for name in os.listdir(src):
            source, target = os.path.join(src, name), os.path.join(dst, name)
            if os.path.exists(target) and filecmp.cmp(source, target, shallow=False):
                continue
            if os.path.lexists(target):
                os.remove(target)
            shutil.copy(source, target)
    return dst
