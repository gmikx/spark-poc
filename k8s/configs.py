#!/usr/bin/env python3
"""ConfigMapy wyprowadzane z plików Compose, żeby nie utrzymywać drugiej kopii: nginx, Grafana i Prometheus. Wypisuje JSON dla kubectl apply."""
import json
import os
import re
import sys

COMPOSE = os.path.join(os.path.dirname(__file__), "..", "compose")
DNS = "10.43.0.10"  # CoreDNS w k3s


def fqdn(name, ns="spark"):
    return f"{name}.{ns}.svc.cluster.local"


def read(*path):
    with open(os.path.join(COMPOSE, *path)) as f:
        return f.read()


def replace(text, old, new):
    if old not in text:
        sys.exit(f"configs.py: nie znaleziono w konfiguracji: {old!r}")
    return text.replace(old, new)


def nginx():
    t = read("proxy", "nginx.conf.template")
    t = replace(t, "resolver 127.0.0.11 valid=10s;", f"resolver {DNS} valid=10s;")
    for old, new in (("http://jupyterhub:8000", f"http://{fqdn('jupyterhub')}:8000"),
                     ("http://neo4j:7687", f"http://{fqdn('neo4j')}:7687"),
                     ("http://neo4j:7474", f"http://{fqdn('neo4j')}:7474"),
                     ("http://admin-auth:8080", f"http://{fqdn('admin-auth', 'spark-admin')}:8080"),
                     ("http://grafana:3000", f"http://{fqdn('grafana', 'spark-admin')}:3000"),
                     ("http://dashboard:8088", f"http://{fqdn('dashboard', 'spark-admin')}:8088")):
        t = replace(t, old, new)
    # "set" musi stać przed "rewrite ... break" (po break moduł rewrite nic już nie wykonuje)
    t = replace(t, "rewrite ^/admin/prometheus/(.*)$ /$1 break;\n            proxy_pass http://10.78.0.5:9090;",
                f"set $pm http://{fqdn('prometheus', 'spark-admin')}:9090;\n            rewrite ^/admin/prometheus/(.*)$ /$1 break;\n            proxy_pass $pm;")
    # na Kubernetesie nie ma mastera Sparka: każda sesja ma własne executory
    t, n = re.subn(r"\n        location \^~ /admin/spark/ \{.*?\n        \}\n", "\n", t, flags=re.S)
    if n != 1:
        sys.exit("configs.py: nie znaleziono sekcji /admin/spark/")
    t = replace(t, "        location ^~ /admin/dashboard/ {", f"""        # panel klastra (tylko odczyt); -base-url w Headlampie odpowiada tej ścieżce, więc bez przepisywania
        location ^~ /admin/headlamp/ {{
            set $hl http://{fqdn('headlamp', 'spark-admin')}:4466;
            proxy_pass $hl;
            proxy_http_version 1.1;
            proxy_set_header Host $http_host;
            proxy_set_header Upgrade $http_upgrade;
            proxy_set_header Connection $connection_upgrade;
            proxy_set_header Authorization "";
            proxy_read_timeout 3600s;
        }}

        location ^~ /admin/dashboard/ {{""")
    # nazwy w /ścieżce/ WebSocket (map) są rozwiązywane z resolvera, więc też muszą być pełne
    return {"default.conf.template": t}


def grafana():
    d = json.loads(read("monitoring", "grafana", "dashboards", "spark-platform.json"))
    ex = 'namespace=~"student-.*",container="spark-kubernetes-executor"'
    nb = 'namespace=~"student-.*",container="notebook"'
    svc = 'namespace=~"spark|spark-admin",container!=""'
    panels = {
        2: ("Executory Sparka", [(f"count(container_memory_working_set_bytes{{{ex}}}) or vector(0)", "")]),
        3: ("Studenci z executorami", [(f"count(count by (namespace) (container_memory_working_set_bytes{{{ex}}})) or vector(0)", "")]),
        4: ("Rdzenie executorów w użyciu", [(f"sum(rate(container_cpu_usage_seconds_total{{{ex}}}[2m])) or vector(0)", "")]),
        5: ("CPU hosta w użyciu (%)", [('100 - avg(rate(node_cpu_seconds_total{mode="idle"}[2m])) * 100', "")]),
        7: ("Sesje użytkowników", [(f"count(container_memory_working_set_bytes{{{nb}}}) or vector(0)", "")]),
        8: ("Executory: CPU wg studenta (rdzenie)", [(f"sum by (namespace) (rate(container_cpu_usage_seconds_total{{{ex}}}[2m]))", "{{namespace}}")]),
        9: ("Executory: pamięć wg studenta", [(f"sum by (namespace) (container_memory_working_set_bytes{{{ex}}})", "{{namespace}}")]),
        16: ("Sesje użytkowników: CPU (rdzenie)", [(f"sum by (namespace) (rate(container_cpu_usage_seconds_total{{{nb}}}[2m]))", "{{namespace}}")]),
        17: ("Sesje użytkowników: pamięć", [(f"sum by (namespace) (container_memory_working_set_bytes{{{nb}}})", "{{namespace}}")]),
        18: ("Usługi: pamięć", [(f"sum by (container) (container_memory_working_set_bytes{{{svc}}})", "{{container}}")]),
        19: ("Usługi: CPU (rdzenie)", [(f"sum by (container) (rate(container_cpu_usage_seconds_total{{{svc}}}[2m]))", "{{container}}")]),
    }
    for p in d["panels"]:
        if p["id"] == 1:
            p["options"]["content"] = re.sub(r'<a href="/admin/spark/"[^>]*>Spark Master UI</a> · ',
                                             '<a href="/admin/headlamp/" target="_blank" rel="noopener">Headlamp (klaster)</a> · ', p["options"]["content"])
        if p["id"] in panels:
            title, targets = panels[p["id"]]
            base = p["targets"][0]
            p["title"] = title
            p["targets"] = [{**base, "expr": e, "legendFormat": legend, "refId": "ABCD"[i]} for i, (e, legend) in enumerate(targets)]
            if p["id"] in (4, 9):
                p.setdefault("fieldConfig", {}).setdefault("defaults", {})["unit"] = "bytes" if p["id"] == 9 else "short"
    return {"spark-platform.json": json.dumps(d, ensure_ascii=False), "obciazenie.json": json.dumps(k6_dashboard(), ensure_ascii=False)}


def k6_dashboard():
    """Pulpit testu obciążeniowego (k8s/loadtest): metryki k6 (remote write) obok zużycia klastra."""
    ds = {"type": "prometheus", "uid": "prometheus"}
    ex = 'namespace=~"student-obc.*",container="spark-kubernetes-executor"'
    panels = []

    def panel(title, targets, x, y, w=12, unit="short", kind="timeseries"):
        panels.append({"id": len(panels) + 1, "type": kind, "title": title, "datasource": ds, "gridPos": {"x": x, "y": y, "w": w, "h": 8},
                       "fieldConfig": {"defaults": {"unit": unit, "custom": {"showPoints": "always", "spanNulls": True}}, "overrides": []},
                       "targets": [{"expr": e, "legendFormat": l, "refId": "ABCDEF"[i], "datasource": ds} for i, (e, l) in enumerate(targets)]})

    panel("Wirtualni studenci", [("max(k6_vus)", "aktywni")], 0, 0, 8)
    panel("Sesje: czas startu", [("max(k6_sesja_start_p50)", "mediana"), ("max(k6_sesja_start_p95)", "95%"), ("max(k6_sesja_start_max)", "najdłużej")], 8, 0, 16, "s")
    panel("Komórki: czas wykonania (95%)", [("max by (komorka) (k6_komorka_p95)", "{{komorka}}")], 0, 8, 16, "s")
    panel("Udane komórki i sesje", [("min(k6_komorki_udane_rate)", "komórki"), ("min(k6_sesje_udane_rate)", "sesje")], 16, 8, 8, "percentunit")
    panel("Executory testowe", [(f"count(container_memory_working_set_bytes{{{ex}}}) or vector(0)", "działające")], 0, 16)
    panel("CPU maszyny (%)", [('100 - avg(rate(node_cpu_seconds_total{mode="idle"}[1m])) * 100', "zajęte")], 12, 16, 12, "percent")
    panel("Obciążenie (load)", [("node_load1", "1 min")], 0, 24)
    panel("Pamięć maszyny (%)", [("100 * (1 - node_memory_MemAvailable_bytes / node_memory_MemTotal_bytes)", "zajęta")], 12, 24, 12, "percent")
    return {"uid": "obciazenie", "title": "Test obciążeniowy", "tags": ["spark"], "schemaVersion": 39, "version": 1, "refresh": "10s",
            "time": {"from": "now-30m", "to": "now"}, "panels": panels}


def prometheus():
    static = lambda job, targets, **extra: {"job_name": job, "static_configs": [{"targets": targets}], **extra}
    sa = "/var/run/secrets/kubernetes.io/serviceaccount"
    api = {"scheme": "https", "tls_config": {"ca_file": sa + "/ca.crt"}, "authorization": {"credentials_file": sa + "/token"}}
    jobs = [
        static("prometheus", ["localhost:9090"]),
        static("grafana", ["grafana:3000"], metrics_path="/admin/grafana/metrics"),  # serwowana spod podścieżki
        static("hdfs-namenode", [fqdn("namenode") + ":9101"]),
        static("hdfs-datanode", [fqdn("datanode") + ":9101", fqdn("datanode2") + ":9101"]),
        static("jupyterhub", [fqdn("jupyterhub") + ":8000"], metrics_path="/hub/metrics"),
        static("node", ["node-exporter:9100"]),
        # zużycie kontenerów (cAdvisor wbudowany w kubelet), przez serwer API klastra
        {"job_name": "containers", **api, "kubernetes_sd_configs": [{"role": "node"}], "relabel_configs": [
            {"target_label": "__address__", "replacement": "kubernetes.default.svc:443"},
            {"source_labels": ["__meta_kubernetes_node_name"], "target_label": "__metrics_path__",
             "replacement": "/api/v1/nodes/$1/proxy/metrics/cadvisor"}]},
    ]
    return {"prometheus.yml": json.dumps({"global": {"scrape_interval": "15s", "evaluation_interval": "30s"}, "scrape_configs": jobs}, indent=1)}


def configmap(name, ns, data):
    return {"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": name, "namespace": ns}, "data": data}


if __name__ == "__main__":
    items = [configmap("nginx-template", "spark", nginx()), configmap("grafana-dashboards", "spark-admin", grafana()),
             configmap("prometheus-config", "spark-admin", prometheus()),
             configmap("ldap-demo", "spark", {n: read("ldap", n) for n in ("bootstrap.ldif", "02-security.ldif")})]
    json.dump({"apiVersion": "v1", "kind": "List", "items": items}, sys.stdout)
