#!/usr/bin/env python3
"""Test obciążeniowy k6 na działającej platformie:  ./stack.sh loadtest [STUDENTÓW] [--czas 180] [--rozbieg 60]

Zakłada w hubie konta testowe obcNN (bez LDAP: wyjątek na czas testu, patrz jupyterhub_config.py) z tokenami, uruchamia k6 jako Job
w klastrze, a na końcu usuwa konta, sesje i dane. Na żywo: Grafana -> "Test obciążeniowy" (/admin/grafana/d/obciazenie).
Raport HTML: <DANE>/k8s/k6/. Przerywa się, gdy ktoś pracuje (--mimo-sesji, żeby uruchomić mimo to).
"""
import argparse
import importlib.util
import json
import os
import sys
import time
import urllib.error
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
spec = importlib.util.spec_from_file_location("obc", os.path.join(HERE, "test-obciazenie.py"))
obc = importlib.util.module_from_spec(spec)
spec.loader.exec_module(obc)   # wspólne: kubectl, lista sesji, sprzątanie kont

HUB = f"http://localhost:{8000 + int(os.environ.get('PORT_BASE', '0'))}/hub/api"
MARKER = "/srv/jupyterhub/loadtest.json"


def hub_exec(code, *args):
    r = obc.k("-n", "spark", "exec", "-i", "deploy/jupyterhub", "-c", "jupyterhub", "--", "python3", "-", *args, input=code)
    if r.returncode != 0:
        sys.exit("hub: " + r.stderr[-1000:])
    return r.stdout.strip().splitlines()[-1] if r.stdout.strip() else ""


# krótkotrwały token pierwszego administratora (jak "jupyterhub token", ale z terminem ważności). Wypisuje: nazwa, identyfikator, token.
# Cofamy go przez API huba, nie w bazie: skasowany za plecami huba wiersz SQLite dostaje ten sam numer co następny token i hub go odrzuca.
ADMIN_TOKEN = '''
import os
from jupyterhub import orm
db = orm.new_session_factory("sqlite:////srv/jupyterhub/jupyterhub.sqlite")()
for name in os.environ["HUB_ADMINS"].split(","):
    user = orm.User.find(db, name.strip())
    if user:
        token = user.new_api_token(note="loadtest", expires_in=7200)
        print(user.name, orm.APIToken.find(db, token).api_id, token); break
'''


def api(token, method, path, body=None):
    req = urllib.request.Request(HUB + path, method=method, data=json.dumps(body).encode() if body is not None else None,
                                 headers={"Authorization": "token " + token})
    try:
        with urllib.request.urlopen(req, timeout=120) as r:
            data = r.read()
            return r.status, json.loads(data) if data else None
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()[:300]


def apply(obj):
    r = obc.k("apply", "-f", "-", input=json.dumps(obj))
    if r.returncode != 0:
        sys.exit(r.stderr)


def job(students, args, report):
    env = [{"name": "TOKENS", "valueFrom": {"secretKeyRef": {"name": "k6-tokens", "key": "tokens"}}}]
    env += [{"name": n, "value": str(v)} for n, v in (
        ("CZAS", args.czas), ("ROZBIEG", args.rozbieg),
        ("K6_PROMETHEUS_RW_SERVER_URL", "http://prometheus:9090/api/v1/write"), ("K6_PROMETHEUS_RW_TREND_STATS", "p(50),p(95),max"),
        ("K6_WEB_DASHBOARD", "true"), ("K6_WEB_DASHBOARD_PERIOD", "5s"), ("K6_WEB_DASHBOARD_EXPORT", "/raporty/" + report))]
    return {"apiVersion": "batch/v1", "kind": "Job", "metadata": {"name": "k6", "namespace": "spark-admin"}, "spec": {
        "backoffLimit": 0, "activeDeadlineSeconds": args.rozbieg + args.czas + 1500, "template": {
            "metadata": {"labels": {"app": "k6"}}, "spec": {
                "restartPolicy": "Never", "automountServiceAccountToken": False, "enableServiceLinks": False,
                "containers": [{"name": "k6", "image": "grafana/k6:2.4.0", "imagePullPolicy": "IfNotPresent", "env": env,
                                "args": ["run", "--no-usage-report", "-o", "experimental-prometheus-rw", "/skrypt/loadtest.js"],
                                "securityContext": {"runAsUser": 0}, "resources": {"limits": {"memory": "2Gi", "cpu": "2"}},
                                "volumeMounts": [{"name": "script", "mountPath": "/skrypt"}, {"name": "reports", "mountPath": "/raporty"}]}],
                "volumes": [{"name": "script", "configMap": {"name": "k6-script"}},
                            {"name": "reports", "hostPath": {"path": "/data/k8s/k6", "type": "DirectoryOrCreate"}}]}}}}


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("studentow", nargs="?", type=int, default=10)
    ap.add_argument("--czas", type=int, default=180, help="sekundy pracy każdego studenta po starcie sesji")
    ap.add_argument("--rozbieg", type=int, default=60, help="sekundy, w których studenci po kolei startują sesje")
    ap.add_argument("--mimo-sesji", action="store_true")
    args = ap.parse_args()
    n = args.studentow
    if not 1 <= n <= 99:
        sys.exit("studentów: od 1 do 99")
    working = obc.foreign_sessions("")
    if working and not args.mimo_sesji:
        sys.exit(f"Ktoś pracuje ({', '.join(working)}): test przerwany. Uruchom później albo dodaj --mimo-sesji.")

    users = [f"obc{i:02d}" for i in range(1, n + 1)]
    admin = None
    report = time.strftime("raport-%Y%m%d-%H%M%S.html")
    result = 1
    try:
        print(f"== konta testowe: {n}", flush=True)
        hub_exec(f"import json,time; json.dump({{'users': {users!r}, 'expires': time.time() + 7200}}, open('{MARKER}', 'w'))")
        found = hub_exec(ADMIN_TOKEN).split()
        if len(found) != 3:
            sys.exit("W bazie huba nie ma żadnego administratora z HUB_ADMINS.")
        admin_name, token_id, admin = found
        status, body = api(admin, "POST", "/users", {"usernames": users})
        if status not in (201, 409):
            sys.exit(f"zakładanie kont w hubie: {status} {body}")
        tokens = {}
        for u in users:
            status, body = api(admin, "POST", f"/users/{u}/tokens", {"note": "loadtest", "expires_in": 7200})
            if status not in (200, 201):
                sys.exit(f"token dla {u}: {status} {body}")
            tokens[u] = body["token"]

        with open(os.path.join(HERE, "k6", "loadtest.js")) as f:
            apply({"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "k6-script", "namespace": "spark-admin"}, "data": {"loadtest.js": f.read()}})
        apply({"apiVersion": "v1", "kind": "Secret", "metadata": {"name": "k6-tokens", "namespace": "spark-admin"}, "stringData": {"tokens": json.dumps(tokens)}})
        obc.k("-n", "spark-admin", "delete", "job", "k6", "--ignore-not-found", "--wait=true")
        apply(job(n, args, report))
        print("== k6 startuje; na żywo: Grafana -> Test obciążeniowy (/admin/grafana/d/obciazenie)", flush=True)
        obc.k("-n", "spark-admin", "wait", "--for=condition=Ready", "pod", "-l", "app=k6", "--timeout=180s")
        obc.sh("true")
        os.system(f"docker exec {obc.NAME} kubectl -n spark-admin logs -f job/k6")
        for _ in range(60):
            status = json.loads(obc.k("-n", "spark-admin", "get", "job", "k6", "-o", "json").stdout).get("status", {})
            if status.get("succeeded") or status.get("failed"):
                break
            time.sleep(2)
        result = 0 if status.get("succeeded") else 1
        print("\n== " + ("ZALICZONY: wszystkie progi spełnione" if result == 0 else "NIEZALICZONY: któryś próg nie został spełniony (patrz wyżej)"))
        print(f"== raport HTML: docker cp {obc.NAME}:/data/k8s/k6/{report} .")
    finally:
        print("== sprzątanie", flush=True)
        obc.k("-n", "spark-admin", "delete", "job", "k6", "--ignore-not-found", "--wait=true")
        obc.k("-n", "spark-admin", "delete", "secret", "k6-tokens", "--ignore-not-found")
        if admin:
            for u in users:
                api(admin, "DELETE", f"/users/{u}/server")
            for u in users:
                for _ in range(60):
                    if api(admin, "DELETE", f"/users/{u}")[0] in (204, 403, 404):
                        break
                    time.sleep(2)
            api(admin, "DELETE", f"/users/{admin_name}/tokens/{token_id}")
        hub_exec(f"import contextlib,glob,os\nfor p in ['{MARKER}', *glob.glob('/nss/obc*')]:\n    with contextlib.suppress(FileNotFoundError): os.unlink(p)")
        obc.cleanup(n)
    sys.exit(result)


if __name__ == "__main__":
    main()
