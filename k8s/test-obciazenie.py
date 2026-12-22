#!/usr/bin/env python3
"""Test obciążeniowy działającej platformy: N syntetycznych studentów naraz uruchamia sesje i liczy na executorach.

    ./test-obciazenie.py <login> [--poziomy 5,15,25,40] [--czas 150]

<login> to student z uruchomioną sesją (wzorzec specyfikacji poda, nic w niej nie zmieniamy). Uruchamiać, gdy nikt inny nie pracuje:
test przerywa się, jeśli widzi inne sesje. Konta obcNN i ich dane są na końcu usuwane (także po przerwaniu Ctrl-C).
Nie obejmuje: logowania i KubeSpawnera (sesje powstają wprost w API) ani obciążenia samego interfejsu w przeglądarce.
"""
import argparse
import concurrent.futures
import json
import os
import statistics
import subprocess
import sys
import threading
import time
import urllib.request

NAME = os.environ.get("K3S_NAME", "spark-k3s")
HERE = os.path.dirname(os.path.abspath(__file__))

# praca jednej sesji: przez `seconds` sekund zapis i odczyt w HDFS, agregacja z shuffle i obliczenia w Pythonie na executorach
WORKLOAD = r'''
import json, sys, time, sparkdb
from pyspark.sql import SparkSession, functions as F
seconds = int(sys.argv[1]); out = {"iteracje": [], "executory": 0}
try:
    t0 = time.time()
    builder = SparkSession.builder.appName("obciazenie").config("spark.ui.showConsoleProgress", "false")
    for kv in sys.argv[2:]: builder = builder.config(*kv.split("=", 1))
    spark = builder.getOrCreate(); sc = spark.sparkContext
    c = sparkdb.cassandra_session()
    # zmiany schematu (CREATE TABLE) wielu studentów naraz Cassandra wykonuje po kolei i bywają dłuższe niż domyślne 10 s sterownika
    t = time.time(); c.execute("CREATE TABLE IF NOT EXISTS o (id int PRIMARY KEY, v text)", timeout=120); out["create_s"] = round(time.time() - t, 1)
    t = time.time()
    for i in range(200): c.execute("INSERT INTO o (id, v) VALUES (%s, %s)", (i, "x" * 100))
    out["insert200_s"] = round(time.time() - t, 1)
    def burn(x):
        import math
        return sum(math.sqrt(i) for i in range(1_500_000)) > 0
    end = time.time() + seconds
    while time.time() < end or not out["iteracje"]:
        t = time.time()
        spark.range(0, 3_000_000, 1, 8).selectExpr("id", "id % 1000 AS g", "rand() AS v").write.mode("overwrite").parquet("obciazenie")
        assert spark.read.parquet("obciazenie").groupBy("g").agg(F.avg("v"), F.count("*")).count() == 1000
        assert sc.parallelize(range(16), 16).map(burn).count() == 16
        if not out["iteracje"]: out["pierwsza_po"] = round(time.time() - t0, 1)
        out["iteracje"].append(round(time.time() - t, 1))
        out["executory"] = max(out["executory"], sc._jsc.sc().getExecutorMemoryStatus().size() - 1)
    spark.stop(); out["ok"] = True
except Exception as e:
    out["ok"] = False; out["blad"] = f"{type(e).__name__}: {e}"[:300]
print("WYNIK " + json.dumps(out))
'''


def sh(*cmd, **kw):
    return subprocess.run(cmd, capture_output=True, text=True, **kw)


def k(*args, **kw):
    return sh("docker", "exec", "-i", NAME, "kubectl", *args, **kw)


def hub_py(*args, timeout=1800):
    with open(os.path.join(HERE, "obciazenie_konta.py")) as f:
        r = k("-n", "spark", "exec", "-i", "deploy/jupyterhub", "-c", "jupyterhub", "--", "python3", "-", *args, input=f.read(), timeout=timeout)
    if r.returncode != 0:
        sys.exit(f"konta {args}: {r.stderr[-1500:]}")


def pods():
    return json.loads(k("get", "pods", "-A", "-o", "json").stdout)["items"]


def foreign_sessions(model):
    return sorted(p["metadata"]["namespace"] for p in pods() if p["metadata"].get("labels", {}).get("app") == "session"
                  and p["metadata"]["namespace"] not in (f"student-{model}",) and not p["metadata"]["namespace"].startswith("student-obc"))


def is_test(p):
    return p["metadata"]["namespace"].startswith("student-obc")


def ready(p):
    return any(c["type"] == "Ready" and c["status"] == "True" for c in p["status"].get("conditions", []))


def meminfo():
    values = dict(line.split()[:2] for line in sh("docker", "exec", NAME, "cat", "/proc/meminfo").stdout.splitlines())
    return (int(values["MemTotal:"]) - int(values["MemAvailable:"])) / 1048576


class Sampler(threading.Thread):
    def __init__(self):
        super().__init__(daemon=True)
        self.stop = threading.Event()
        self.data = {"executory_dzialajace": [0], "pody_czekajace": [0], "ram_gb": [0], "load": [0], "hub_ms": [0]}

    def run(self):
        while not self.stop.is_set():
            try:
                items = [p for p in pods() if is_test(p)]
                ex = [p for p in items if p["metadata"].get("labels", {}).get("spark-role") == "executor"]
                self.data["executory_dzialajace"].append(sum(p["status"].get("phase") == "Running" for p in ex))
                self.data["pody_czekajace"].append(sum(p["status"].get("phase") == "Pending" for p in items))
                self.data["ram_gb"].append(meminfo())
                self.data["load"].append(float(sh("docker", "exec", NAME, "cat", "/proc/loadavg").stdout.split()[0]))
                t = time.time()
                urllib.request.urlopen("http://localhost:8000/hub/health", timeout=30).read()
                self.data["hub_ms"].append((time.time() - t) * 1000)
            except Exception as e:  # próbkowanie nie może przerwać testu
                print(f"  (próbka nieudana: {type(e).__name__})", flush=True)
            self.stop.wait(5)


def platform_restarts():
    return sum(c.get("restartCount", 0) for p in pods() if p["metadata"]["namespace"].startswith("spark")
               for c in p["status"].get("containerStatuses", []))


def run_level(n, args):
    created = time.time()
    hub_py("sesje", str(n), args.login)
    ready_at = {}
    while len(ready_at) < n and time.time() - created < 300:
        for p in pods():
            ns = p["metadata"]["namespace"]
            if is_test(p) and p["metadata"]["name"] == "session" and ready(p):
                ready_at.setdefault(ns, time.time() - created)
        time.sleep(2)
    restarts_before = platform_restarts()
    sampler = Sampler()
    sampler.start()

    def work(ns):
        script = 'while IFS= read -r -d "" kv; do export "$kv"; done < /proc/1/environ; cd "$HOME"; exec timeout 900 python3 - "$0" "$@"'
        try:
            r = k("-n", ns, "exec", "-i", "session", "-c", "notebook", "--", "bash", "-c", script, str(args.czas), *args.conf, input=WORKLOAD, timeout=960)
        except subprocess.TimeoutExpired:
            return {"ok": False, "blad": "przekroczony czas", "iteracje": [], "executory": 0}
        for line in r.stdout.splitlines():
            if line.startswith("WYNIK "):
                return json.loads(line[6:])
        return {"ok": False, "blad": (r.stderr or r.stdout)[-300:], "iteracje": [], "executory": 0}

    with concurrent.futures.ThreadPoolExecutor(max_workers=n) as pool:
        results = list(pool.map(work, ready_at))
    sampler.stop.set()
    sampler.join()

    restarts = platform_restarts() - restarts_before
    ooms = sum(c.get("lastState", {}).get("terminated", {}).get("reason") == "OOMKilled"
               for p in pods() if is_test(p) for c in p["status"].get("containerStatuses", []))
    k("delete", "pods", "-A", "-l", "app=session", "--field-selector", f"metadata.namespace!=student-{args.login}", "--wait=true", timeout=600)
    for _ in range(60):
        if not any(is_test(p) for p in pods()):
            break
        time.sleep(3)

    ok = [r for r in results if r["ok"]]
    iterations = [t for r in ok for t in r["iteracje"]]
    d = sampler.data
    row = {
        "studentów": n, "sesje_gotowe": len(ready_at), "udane": len(ok),
        "start_sesji_s": [round(statistics.median(ready_at.values()), 1), round(max(ready_at.values()), 1)] if ready_at else None,
        "pierwszy_wynik_s": [round(statistics.median(r["pierwsza_po"] for r in ok), 1), max(r["pierwsza_po"] for r in ok)] if ok else None,
        "iteracja_s": [round(statistics.median(iterations), 1), max(iterations)] if iterations else None,
        "executory_na_sesję": [min(r["executory"] for r in ok), round(statistics.median(r["executory"] for r in ok), 1)] if ok else None,
        "executory_naraz_max": max(d["executory_dzialajace"]), "pody_czekające_max": max(d["pody_czekajace"]),
        "ram_max_gb": round(max(d["ram_gb"]), 1), "load_max": max(d["load"]), "hub_ms_max": round(max(d["hub_ms"])),
        "create_table_s_max": max((r.get("create_s", 0) for r in results), default=0),
        "insert_200_s_max": max((r.get("insert200_s", 0) for r in results), default=0),
        "restarty_platformy": restarts, "oom_sesji": ooms,
        "błędy": sorted({r["blad"] for r in results if not r["ok"]})[:3],
    }
    print("POZIOM " + json.dumps(row, ensure_ascii=False), flush=True)
    return row


def cleanup(n):
    print("== sprzątanie kont testowych", flush=True)
    hub_py("usun", str(n))
    logins = [f"obc{i:02d}" for i in range(1, n + 1)]
    # przestrzenie i wolumeny usuwamy jako administrator klastra: konto huba celowo nie ma prawa "delete" na tych zasobach
    for kind, names in (("namespace", [f"student-{u}" for u in logins]),
                        ("persistentvolume", [f"student-{u}-{v}" for u in logins for v in ("home", "shared")])):
        r = k("delete", kind, *names, "--ignore-not-found", "--wait=true", timeout=600)
        if r.returncode != 0:
            print(f"Nie usunięto ({kind}): {r.stderr[-500:]}")
    paths = " ".join(f"/user/{u}" for u in logins)
    k("-n", "spark", "exec", "deploy/namenode", "-c", "namenode", "--", "bash", "-c",
      f"export KRB5CCNAME=/tmp/cc.obc; kinit -kt /etc/secrets/hdfs.keytab nn/namenode && hdfs dfs -rm -r -f -skipTrash {paths}; kdestroy", timeout=600)
    k("-n", "spark", "exec", "deploy/kadmin", "--", "bash", "-c",
      "; ".join(f"kadmin.local -q 'delprinc -force {u}' >/dev/null" for u in logins), timeout=600)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("login")
    ap.add_argument("--poziomy", default="5,15,25,40")
    ap.add_argument("--czas", type=int, default=150, help="ile sekund liczy każda sesja")
    ap.add_argument("--conf", action="append", default=[], help="ustawienie Sparka tylko na czas testu, np. spark.dynamicAllocation.maxExecutors=2")
    args = ap.parse_args()
    levels = [int(x) for x in args.poziomy.split(",")]
    if foreign_sessions(args.login):
        sys.exit(f"Ktoś pracuje ({foreign_sessions(args.login)}): test obciążeniowy przerwany.")
    if k("-n", f"student-{args.login}", "get", "pod", "session").returncode != 0:
        sys.exit(f"{args.login} nie ma uruchomionej sesji (wzorzec).")
    top = max(levels)
    try:
        print(f"== zakładam {top} kont testowych", flush=True)
        t = time.time()
        hub_py("konta", str(top))
        print(f"   {time.time() - t:.0f} s", flush=True)
        for n in levels:
            if foreign_sessions(args.login):
                print("Ktoś zaczął pracę: przerywam.")
                break
            row = run_level(n, args)
            if row["udane"] < 0.8 * n or row["restarty_platformy"]:
                print("Przerywam na tym poziomie (za dużo błędów albo restarty usług).")
                break
    finally:
        cleanup(top)


if __name__ == "__main__":
    main()
