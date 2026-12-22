# Uruchamiane w podzie huba przez test-obciazenie.py: syntetyczne konta obcNN i ich sesje o specyfikacji takiej jak sesja wzorcowa.
#   python3 - konta N | sesje N <login-wzorca> | usun N
import copy
import json
import os
import shutil
import sys

sys.path.insert(0, "/etc/jupyterhub")
import k8s_student as k8s
import spark_provision as prov


def account(i):
    return f"obc{i:02d}", 65100 + i, f"/home/obciazenie/obc{i:02d}"


def create(n):
    for i in range(1, n + 1):
        login, uid, home = account(i)
        os.makedirs(home, exist_ok=True)
        os.chown(home, uid, uid)
        prov.ensure_cassandra_account(login)
        prov.ensure_neo4j_account(login)
        prov.ensure_hdfs_home(login)
        prov.write_connection_file(home, uid, uid, login)
        prov.ensure_krb_principal(login, home, uid, uid)
        ns = k8s.ensure_namespace(login, uid, uid)
        k8s.ensure_config(ns, uid, uid)
        k8s.ensure_volume(ns, "home", k8s.node_path(home))
        k8s.ensure_volume(ns, "shared", "/data/shared-data")
        k8s.apply({"apiVersion": "v1", "kind": "ConfigMap", "metadata": k8s.meta("nss", ns),
                   "data": {"passwd": f"{login}:x:{uid}:{uid}::{home}:/bin/bash\n", "group": f"g{uid}:x:{uid}:\n"}})


def sessions(n, model_login):
    model = k8s.api("GET", f"/api/v1/namespaces/{k8s.namespace_of(model_login)}/pods/session")["spec"]
    for key in ("nodeName", "serviceAccount", "tolerations", "priority"):
        model.pop(key, None)
    model["volumes"] = [v for v in model["volumes"] if not v["name"].startswith("kube-api-access")]
    k8s.PATHS["Pod"] = "/api/v1/namespaces/{ns}/pods"
    for i in range(1, n + 1):
        login, uid, home = account(i)
        spec = copy.deepcopy(model)
        spec["securityContext"] = k8s.pod_security(uid, uid)
        for c in spec["initContainers"] + spec["containers"]:
            c["volumeMounts"] = [m for m in c.get("volumeMounts", []) if not m["name"].startswith("kube-api-access")]
            c["securityContext"] = k8s.CONTAINER_SECURITY
        main = spec["containers"][0]
        for m in main["volumeMounts"]:
            if m["name"] == "home":
                m["mountPath"] = home
        main["workingDir"] = home
        for e in main["env"]:
            if e["name"] == "HOME":
                e["value"] = home
            elif e["name"] in ("USER", "HADOOP_USER_NAME", "JUPYTERHUB_USER", "CASSANDRA_USER", "CASSANDRA_KEYSPACE"):
                e["value"] = login
            elif "PASSWORD" in e["name"] or "TOKEN" in e["name"]:  # nie kopiujemy sekretów wzorca; test czyta connection.json
                e["value"] = "nieuzywane"
        main["args"] = ["bash", "-c", "export SPARK_LOCAL_HOSTNAME=$(hostname -i | awk '{print $1}'); . /usr/local/bin/spark-krb-session; exec sleep infinity"]
        for key in ("command", "ports", "readinessProbe", "livenessProbe"):
            main.pop(key, None)
        k8s.apply({"apiVersion": "v1", "kind": "Pod", "metadata": k8s.meta("session", k8s.namespace_of(login), app="session"), "spec": spec})


def remove(n):
    """Konta w bazach i katalogi domowe. Przestrzenie, wolumeny (hub nie ma prawa ich usuwać), HDFS i principale usuwa test-obciazenie.py."""
    from cassandra.auth import PlainTextAuthProvider
    from cassandra.cluster import Cluster
    from neo4j import GraphDatabase

    cluster = Cluster([os.environ["CASSANDRA_HOST"]], protocol_version=5,
                      auth_provider=PlainTextAuthProvider(os.environ["CASSANDRA_ADMIN_USER"], os.environ["CASSANDRA_ADMIN_PASSWORD"]))
    session = cluster.connect()
    with GraphDatabase.driver("bolt://neo4j:7687", auth=("neo4j", os.environ["NEO4J_PASSWORD"])) as neo:
        for i in range(1, n + 1):
            login, _, home = account(i)
            role = prov.role_name(login)
            session.execute(f'DROP KEYSPACE IF EXISTS "{role}"', timeout=60)
            session.execute(f'DROP ROLE IF EXISTS "{role}"')
            neo.execute_query(f"DROP USER `{role}` IF EXISTS", database_="system")
            shutil.rmtree(home, ignore_errors=True)
    cluster.shutdown()


command, count = sys.argv[1], int(sys.argv[2])
{"konta": lambda: create(count), "sesje": lambda: sessions(count, sys.argv[3]), "usun": lambda: remove(count)}[command]()
print("ok", command, json.dumps(count))
