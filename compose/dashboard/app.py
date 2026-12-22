import os
import re
import time

import docker
import requests
from flask import Flask, jsonify, send_from_directory

NETWORK = os.environ.get("DOCKER_NETWORK", "spark_net")
PROJECT = os.environ.get("COMPOSE_PROJECT", "spark")
MASTER_URL = os.environ.get("SPARK_MASTER_UI", "http://spark-master:8080")
LOCAL_NODE = os.environ.get("LOCAL_NODE_NAME", "host")
NODE_NAMES = dict(p.split("=", 1) for p in os.environ.get("NODE_NAMES", "").split(",") if "=" in p)

KUBE = os.environ.get("SPAWNER") == "kube"

app = Flask(__name__, static_folder="static")
client = None if KUBE else docker.from_env()

ROLES = {
    "spark-master": "spark-master",
    "cassandra": "cassandra",
    "neo4j": "neo4j",
    "jupyterhub": "hub",
    "openldap": "ldap",
    "nfs": "nfs",
    "wan-gw": "tunnel",
    "wan-ws": "tunnel",
    "dashboard": "dashboard",
    "proxy": "proxy",
    "ssh-gateway": "gateway",
    "namenode": "hdfs",
    "prometheus": "monitoring",
    "grafana": "monitoring",
    "node-exporter": "monitoring",
    "cadvisor": "monitoring",
    "admin-auth": "monitoring",
}
PREFIXES = (("spark-worker", "spark-worker"), ("datanode", "hdfs"))


def role_of(name, labels):
    service = labels.get("com.docker.compose.service")
    if service in ROLES:
        return ROLES[service]
    for prefix, role in PREFIXES:
        if service and service.startswith(prefix):
            return role
    if name.startswith("spark-user-"):
        return "notebook"
    return "other"


def container_nodes():
    nodes, env_of = {}, {}
    for c in client.containers.list(all=True):
        nets = c.attrs["NetworkSettings"]["Networks"]
        labels = c.labels
        in_project = labels.get("com.docker.compose.project") == PROJECT
        if NETWORK not in nets and not in_project:
            continue
        if "com.docker.compose.container-number" not in labels:
            labels = {k: v for k, v in labels.items() if not k.startswith("com.docker.compose.")}
        service = labels.get("com.docker.compose.service") or c.name
        health = c.attrs["State"].get("Health", {}).get("Status")
        status = c.status if not health or c.status != "running" else (
            "running" if health == "healthy" else health)
        nodes[service if labels.get("com.docker.compose.service") else c.name] = {
            "id": service if labels.get("com.docker.compose.service") else c.name,
            "label": service,
            "kind": role_of(c.name, labels),
            "status": status,
            "host": LOCAL_NODE,
            "ip": (nets.get(NETWORK) or next(iter(nets.values()), {})).get("IPAddress"),
            "image": c.attrs["Config"]["Image"],
            "depends_on": [d.split(":")[0] for d in labels.get("com.docker.compose.depends_on", "").split(",") if d],
        }
        env_of[nodes[service if labels.get("com.docker.compose.service") else c.name]["id"]] = c.attrs["Config"].get("Env") or []
    return nodes, env_of


def spark_state():
    try:
        return requests.get(f"{MASTER_URL}/json/", timeout=2).json()
    except Exception:
        return None


def pod_nodes():
    """Kubernetes: te same węzły grafu co z Dockera, ale z listy podów (usługi platformy, sesje i executory studentów)."""
    sa = "/var/run/secrets/kubernetes.io/serviceaccount"
    with open(sa + "/token") as f:
        headers = {"Authorization": "Bearer " + f.read()}
    pods = requests.get("https://kubernetes.default.svc/api/v1/pods", headers=headers, verify=sa + "/ca.crt", timeout=5).json()["items"]
    nodes, env_of = {}, {}
    for p in pods:
        ns, labels = p["metadata"]["namespace"], p["metadata"].get("labels", {})
        student = ns.removeprefix("student-") if ns.startswith("student-") else None
        if not student and ns not in ("spark", "spark-admin"):
            continue
        if student and labels.get("spark-role") == "executor":
            ident, kind, label = f"{student}/{p['metadata']['name'][-6:]}", "spark-worker", "executor " + student
        elif student:
            ident, kind, label = "spark-user-" + student, "notebook", "spark-user-" + student
        else:
            label = labels.get("app", p["metadata"]["name"])
            ident, kind = label, role_of(label, {"com.docker.compose.service": label})
        conditions = {c["type"]: c["status"] for c in p["status"].get("conditions", [])}
        phase = p["status"].get("phase")
        nodes[ident] = {"id": ident, "label": label, "kind": kind, "host": LOCAL_NODE, "ip": p["status"].get("podIP"),
                        "status": "running" if phase == "Running" and conditions.get("Ready") == "True" else (phase or "").lower(),
                        "image": p["spec"]["containers"][0]["image"], "depends_on": [], "student": student}
        env_of[ident] = []
    return nodes, env_of


def build_graph():
    nodes, env_of = pod_nodes() if KUBE else container_nodes()
    edges = []

    def edge(src, dst, kind):
        if src in nodes and dst in nodes:
            edges.append({"source": src, "target": dst, "kind": kind})

    # Krawędzie opisują przepływy (nie kolejność startu): ruch HTTP, zlecanie zadań, dane, rejestrację
    edge("proxy", "jupyterhub", "http")
    edge("ssh-gateway", "spark-master", "spark")
    edge("jupyterhub", "cassandra", "provision")
    edge("jupyterhub", "namenode", "provision")
    edge("grafana", "prometheus", "monitor")
    for n in list(nodes.values()):
        if n["kind"] == "hdfs" and n["id"].startswith("datanode"):
            edge(n["id"], "namenode", "registered")
        if n["kind"] == "notebook":
            edge("jupyterhub", n["id"], "spawns")
            edge(n["id"], "spark-master", "spark")
            edge(n["id"], "namenode", "data")
            env = dict(e.split("=", 1) for e in env_of[n["id"]] if "=" in e)
            if env.get("CASSANDRA_HOST"):
                edge(n["id"], env["CASSANDRA_HOST"], "data")
            m = re.match(r"\w+://([^:/]+)", env.get("NEO4J_URI", ""))
            if m:
                edge(n["id"], m.group(1), "data")

    if KUBE:  # bez mastera: executory należą do sesji swojego studenta
        for n in list(nodes.values()):
            if n["kind"] == "notebook":
                edge("jupyterhub", n["id"], "spawns")
                edge(n["id"], "namenode", "data")
                edge(n["id"], "cassandra", "data")
                edge(n["id"], "neo4j", "data")
            elif n.get("student"):
                edge("spark-user-" + n["student"], n["id"], "spark")
        return {"time": time.time(), "master_alive": True, "nodes": list(nodes.values()), "edges": edges}

    spark = spark_state()
    master_up = bool(spark) and spark.get("status") == "ALIVE"
    if "spark-master" in nodes:
        nodes["spark-master"]["spark"] = (
            {"status": spark["status"], "apps": len(spark["activeapps"]),
             "cores": spark["cores"], "coresused": spark["coresused"]} if spark else None)

    by_ip = {n["ip"]: n["id"] for n in nodes.values() if n.get("ip")}
    for w in (spark or {}).get("workers", []):
        if w["state"] == "DEAD":
            continue
        wid = by_ip.get(w["host"])
        if wid is None:
            wid = "worker@" + w["host"]
            nodes[wid] = {
                "id": wid, "label": "spark-worker", "kind": "spark-worker",
                "host": NODE_NAMES.get(w["host"], w["host"]), "ip": w["host"],
                "image": "", "depends_on": [],
            }
            edge_target = "wan-gw"
            edge(wid, edge_target, "tunnel")
        nodes[wid]["status"] = "running" if w["state"] == "ALIVE" else w["state"].lower()
        nodes[wid]["spark"] = {"state": w["state"], "cores": w["cores"],
                               "coresused": w["coresused"], "memory": w["memory"],
                               "memoryused": w["memoryused"]}
        edge(wid, "spark-master", "registered")

    return {"time": time.time(), "master_alive": master_up,
            "nodes": list(nodes.values()), "edges": edges}


@app.after_request
def no_cache(resp):
    resp.headers["Cache-Control"] = "no-store"
    return resp


@app.get("/api/graph")
def graph():
    try:
        return jsonify(build_graph())
    except Exception as e:
        return jsonify({"error": str(e)}), 500


@app.get("/")
def index():
    return send_from_directory("static", "index.html")
