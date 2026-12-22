#!/usr/bin/env bash
# Test izolacji na działającej platformie: ./test-izolacji.sh <atakujący> <ofiara>. Obaj muszą mieć uruchomione sesje.
set -uo pipefail
A=${1:?użycie: $0 <atakujący> <ofiara>}; B=${2:?}
NAME=${K3S_NAME:-spark-k3s}
k() { docker exec -i "$NAME" kubectl "$@"; }
# skrypt Pythona ze stdin, wykonany w sesji ze środowiskiem procesu notebooka
run() { k -n "student-$1" exec -i session -c notebook -- bash -c 'while IFS= read -r -d "" kv; do export "$kv"; done < /proc/1/environ; cd "$HOME"; python3 - "$@"' -- "${@:2}" 2>"${ERR:-/dev/null}"; }
FAILED=0
LOG=$(mktemp)

echo "== $B: praca w tle"
run "$B" > "$LOG" <<'PY' &
import time, sparkdb
from pyspark.sql import SparkSession
s = SparkSession.builder.getOrCreate()
s.sparkContext.parallelize(["sekret"] * 100, 2).saveAsTextFile("izolacja/" + s.sparkContext.applicationId)
c = sparkdb.cassandra_session(); c.execute("CREATE TABLE IF NOT EXISTS izolacja (id int PRIMARY KEY)")
open("prywatny.txt", "w").write("sekret")
print("GOTOWE", s.sparkContext.parallelize(range(100), 2).sum(), flush=True)
time.sleep(150)
s.stop()
PY
BG=$!
for _ in $(seq 90); do grep -q GOTOWE "$LOG" && break; sleep 2; done
grep -q "GOTOWE 4950" "$LOG" && echo "OK    $B: zadanie na executorach, HDFS, Cassandra" || { echo "BŁĄD  $B: zadanie nie przeszło"; cat "$LOG"; exit 1; }
B_IP=$(k -n "student-$B" get pod session -o jsonpath='{.status.podIP}')
LISTEN=$(run "$B" "$B_IP" <<'PY'
import socket, sys
print(all(socket.socket().connect_ex((sys.argv[1], p)) == 0 for p in (7078, 7100, 4040)))
PY
)
[ "$LISTEN" = True ] && echo "OK    kontrola: sterownik $B słucha na 7078, 7100, 4040" || { echo "BŁĄD  sterownik $B nie słucha"; FAILED=1; }
TARGETS=$(k -n "student-$B" get pods -o jsonpath='{range .items[*]}{.status.podIP}{" "}{end}')

echo "== $A próbuje"
run "$A" "$A" "$B" "$TARGETS" <<'PY' || FAILED=1
import json, os, socket, ssl, subprocess, sys, urllib.request, urllib.error
import sparkdb
from pyspark.sql import SparkSession
me_login, other = sys.argv[1], sys.argv[2]; targets = sys.argv[3].split()
bad = []
def check(name, ok, extra=""):
    print(("OK    " if ok else "BŁĄD  ") + name + (f"  | {extra}" if extra else ""), flush=True); ok or bad.append(name)
s = SparkSession.builder.getOrCreate(); sc = s.sparkContext
s.range(1000).repartition(2).write.mode("overwrite").parquet("moje")
check("własne dane: zapis i odczyt przez executory", s.read.parquet("moje").count() == 1000)
def sh(cmd, env=None):
    r = subprocess.run(cmd, capture_output=True, text=True, env={**os.environ, **(env or {})}, timeout=120); return r.returncode, r.stdout + r.stderr

print("-- HDFS, katalogi, bazy")
# katalogi /user/<login> mają prawa 755 (jak w Compose): inni mogą czytać, nie mogą pisać
rc, out = sh(["hdfs", "dfs", "-touchz", f"/user/{other}/atak"]);                       check("HDFS: zapis do cudzego katalogu odrzucony", rc != 0 and "Permission denied" in out)
rc, out = sh(["hdfs", "dfs", "-touchz", f"/user/{other}/atak"], {"HADOOP_USER_NAME": other}); check("HDFS: HADOOP_USER_NAME nic nie zmienia", rc != 0 and "Permission denied" in out)
rc, out = sh(["hdfs", "dfs", "-ls", "/user/" + other], {"KRB5CCNAME": "FILE:/tmp/brak"}); check("HDFS: bez biletu nie ma dostępu", rc != 0)
try:
    s.range(1).write.parquet(f"hdfs://namenode:8020/user/{other}/atak_spark"); check("Spark nie zapisze w cudzym katalogu", False)
except Exception as e:
    check("Spark nie zapisze w cudzym katalogu", "Permission denied" in str(e))
home_root = os.path.dirname(os.path.expanduser("~"))
check("w podzie jest tylko własny katalog domowy", os.listdir(home_root) == [me_login], str(os.listdir(home_root)))
c = sparkdb.cassandra_session()
try:
    c.execute(f'SELECT * FROM "u{other}".izolacja'); check("Cassandra: cudzy keyspace niedostępny", False)
except Exception as e:
    check("Cassandra: cudzy keyspace niedostępny", "Unauthorized" in str(e) or "no permission" in str(e) or "has no SELECT" in str(e), str(e)[:80])

print("-- API Kubernetesa (token konta sesji)")
SA = "/var/run/secrets/kubernetes.io/serviceaccount"
def api(method, path, body=None):
    req = urllib.request.Request("https://kubernetes.default.svc" + path, method=method, data=json.dumps(body).encode() if body else None,
        headers={"Authorization": "Bearer " + open(SA + "/token").read(), "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, context=ssl.create_default_context(cafile=SA + "/ca.crt"), timeout=15) as r: return r.status, r.read().decode()
    except urllib.error.HTTPError as e: return e.code, e.read().decode()
mine, theirs = f"/api/v1/namespaces/student-{me_login}", f"/api/v1/namespaces/student-{other}"
check("kontrola: widzi własne pody", api("GET", mine + "/pods")[0] == 200)
for name, path in [("cudze pody", theirs + "/pods"), ("cudze konfiguracje", theirs + "/configmaps"), ("własne sekrety przez API", mine + "/secrets"),
                   ("sekrety klastra", "/api/v1/secrets"), ("wolumeny klastra", "/api/v1/persistentvolumes")]:
    st = api("GET", path)[0]; check(f"brak dostępu: {name}", st == 403, str(st))
safe = lambda: {"securityContext": {"runAsNonRoot": True, "runAsUser": os.getuid(), "seccompProfile": {"type": "RuntimeDefault"}},
                "containers": [{"name": "x", "image": "spark/spark-node:latest", "imagePullPolicy": "Never", "command": ["sleep", "5"],
                                "securityContext": {"allowPrivilegeEscalation": False, "capabilities": {"drop": ["ALL"]}}}]}
pod = lambda **spec: {"apiVersion": "v1", "kind": "Pod", "metadata": {"name": "atak"}, "spec": {**safe(), **spec}}
st, body = api("POST", theirs + "/pods", pod());  check("nie można uruchomić poda u innego studenta", st == 403, str(st))
for name, extra in [("hostPath", {"volumes": [{"name": "h", "hostPath": {"path": "/data/homes"}}]}), ("hostNetwork", {"hostNetwork": True}),
                    ("jako root", {"securityContext": {"runAsUser": 0, "seccompProfile": {"type": "RuntimeDefault"}}})]:
    st, body = api("POST", mine + "/pods", pod(**extra)); check(f"pod {name} odrzucony", st == 403 and "PodSecurity" in body, str(st))
priv = safe()["containers"]; priv[0]["securityContext"] = {"privileged": True}
st, body = api("POST", mine + "/pods", pod(containers=priv)); check("pod uprzywilejowany odrzucony", st == 403 and "PodSecurity" in body, str(st))
svc = lambda **sp: {"apiVersion": "v1", "kind": "Service", "metadata": {"name": "atak"}, "spec": {"ports": [{"port": 8020}], **sp}}
st, body = api("POST", mine + "/services", svc(externalIPs=["192.0.2.10"])); check("usługa z externalIPs odrzucona", st in (403, 422) and "externalIPs" in body, str(st))
st, body = api("POST", mine + "/services", svc(type="NodePort"));            check("usługa NodePort odrzucona", st == 403 and "quota" in body, str(st))
claim = {"apiVersion": "v1", "kind": "PersistentVolumeClaim", "metadata": {"name": "atak"}, "spec": {"accessModes": ["ReadWriteMany"],
         "storageClassName": "", "volumeName": f"student-{other}-home", "resources": {"requests": {"storage": "1Gi"}}}}
st, body = api("POST", mine + "/persistentvolumeclaims", claim); check("nie można podpiąć cudzego katalogu domowego (PVC)", st == 403, str(st))

print("-- sieć i procesy")
def reach(ip, port):
    import socket
    c = socket.socket(); c.settimeout(4)
    try: c.connect((ip, port)); return "połączono"
    except OSError: return "brak"
    finally: c.close()
my_ip = socket.gethostbyname(socket.gethostname())
own = sc.parallelize(range(2), 2).map(lambda _: reach("driver", 7078)).collect()
check("kontrola: executory łączą się z własnym sterownikiem", set(own) == {"połączono"}, str(own))
res = [reach(ip, p) for ip in targets for p in (7078, 7100, 4040, 8888)]
check("z sesji nie da się połączyć z cudzymi podami", "połączono" not in res and len(res) >= 8)
ex = sc.parallelize(range(2), 2).map(lambda _: [reach(ip, p) for ip in targets for p in (7078, 7100)]).collect()
check("z executorów też nie", all("połączono" not in r for r in ex))
for host, port in [("kadmin", 749), ("namenode", 9870), ("neo4j", 7474), ("grafana.spark-admin", 3000), ("prometheus.spark-admin", 9090),
                   ("ui-proxy.spark-admin", 8080), ("admin-auth.spark-admin", 8080), ("jupyterhub", 8000), ("openldap", 389)]:
    check(f"usługa niedostępna z sesji: {host}:{port}", reach(host, port) == "brak")
def procs(_):
    import os
    out = []
    for p in os.listdir("/proc"):
        if p.isdigit():
            try: out.append(open(f"/proc/{p}/cmdline").read().split("\0"))
            except OSError: pass
    yield sorted({a[i + 1] for a in out for i, x in enumerate(a[:-1]) if x == "--app-id"})
seen = sc.parallelize(range(2), 2).mapPartitions(procs).collect()
check("executor widzi tylko procesy własnej aplikacji", all(a == [sc.applicationId] for a in seen), str(seen)[:80])
s.stop()
sys.exit(1 if bad else 0)
PY

wait $BG; rm -f "$LOG"
echo; [ $FAILED = 0 ] && echo "WYNIK: wszystkie sprawdzenia przeszły" || { echo "WYNIK: są błędy"; exit 1; }
