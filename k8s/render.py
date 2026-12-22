#!/usr/bin/env python3
"""Wstawia wartości z pliku .env (tego samego co dla Compose) do manifestów i wypisuje całość na wyjście: render.py .env manifests/*.yaml
Miejsca do podstawienia mają postać __NAZWA__ i stoją wewnątrz cudzysłowów, a wartość jest kodowana jak napis JSON."""
import json
import re
import sys

DEFAULTS = {
    "LDAP_URI": "ldap://openldap", "LDAP_BASE_DN": "dc=poc,dc=local", "LDAP_USER_SEARCH_BASE": "", "LDAP_TLS_REQCERT": "demand",
    "LDAP_BIND_DN": None, "LDAP_BIND_PASSWORD": None, "LDAP_ADMIN_PASSWORD": "ldapadmin",
    "HUB_ADMINS": "4alice", "ACCESS_GROUP": "sparkusers", "ADMIN_GROUP": "sparkadmins",
    "CASSANDRA_ADMIN_PASSWORD": "cassandra", "CASSANDRA_PASSWORD_SECRET": "poc-secret-change-me", "CASSANDRA_CLUSTER_NAME": "Spark Cluster",
    "CASSANDRA_HEAP": "512M", "NEO4J_PASSWORD": "pocpassword", "NEO4J_HEAP": "1g", "NEO4J_PAGECACHE": "512m",
    "HDFS_ADMIN_USER": "hdfsadmin", "HDFS_NN_HEAP": "1g", "HDFS_DN_HEAP": "1g", "HDFS_UI_USERS": None,
    "KRB_REALM": "SPARK.EXAMPLE.ORG", "KRB_MASTER_PASSWORD": "demo-master-change-me", "KRB_TLS_PASSWORD": "demo-tls-change-me",
    "KRB_TICKET_LIFETIME": "24h", "KRB_RENEW_LIFETIME": "7d", "KRB_RENEW_INTERVAL": "1800",
    "USER_MEM_LIMIT": "4G", "USER_CPU_LIMIT": "2", "USER_IDLE_TIMEOUT": "900", "KERNEL_IDLE_TIMEOUT": "600", "STUDENT_HOSTNAME": "spark0",
    "EXECUTOR_MEMORY": "1g", "EXECUTOR_MAX": "2", "EXECUTOR_CPU_REQUEST": "250m", "STUDENT_MAX_MEMORY": "14Gi",
    "PUBLIC_HOST": "spark.example.org", "GRAFANA_ADMIN_PASSWORD": "change-me-grafana", "PROMETHEUS_RETENTION": "30d", "LOCAL_NODE_NAME": "spark0",
}


def load_env(path):
    values = dict(DEFAULTS)
    with open(path) as f:
        for line in f:
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                key, value = line.split("=", 1)
                if len(value) > 1 and value[0] == value[-1] and value[0] in "\"'":
                    value = value[1:-1]
                values[key] = value
    # te same zależności co w plikach Compose
    if values["LDAP_BIND_DN"] is None:
        values["LDAP_BIND_DN"] = "cn=admin,dc=poc,dc=local"
    if values["LDAP_BIND_PASSWORD"] is None:
        values["LDAP_BIND_PASSWORD"] = values["LDAP_ADMIN_PASSWORD"]
    values["HDFS_UI_USERS"] = values["HDFS_UI_USERS"] or values["HUB_ADMINS"]
    return values


# wartości tajne nie trafiają do manifestów podów (widać je w panelach i "kubectl get -o yaml"), tylko do obiektów Secret
SECRETS = ("LDAP_BIND_PASSWORD", "LDAP_ADMIN_PASSWORD", "CASSANDRA_ADMIN_PASSWORD", "CASSANDRA_PASSWORD_SECRET", "NEO4J_PASSWORD",
           "KRB_MASTER_PASSWORD", "KRB_TLS_PASSWORD", "GRAFANA_ADMIN_PASSWORD", "NEO4J_AUTH")
ENV_SECRET = re.compile(r'\{name: ([^,{}]+), value: "__(%s)__"\}' % "|".join(SECRETS))


def secrets(values):
    data = {**{k: values[k] for k in SECRETS if k != "NEO4J_AUTH"}, "NEO4J_AUTH": "neo4j/" + values["NEO4J_PASSWORD"]}
    return "".join("---\n" + json.dumps({"apiVersion": "v1", "kind": "Secret", "metadata": {"name": "platform", "namespace": ns}, "stringData": data}) + "\n"
                   for ns in ("spark", "spark-admin"))


def render(text, values):
    def repl(m):
        return json.dumps(values[m.group(1)])[1:-1]
    text = ENV_SECRET.sub(r"{name: \1, valueFrom: {secretKeyRef: {name: platform, key: \2}}}", text)
    return re.sub(r"__([A-Z][A-Z0-9_]*?)__", repl, text)


if __name__ == "__main__":
    env = load_env(sys.argv[1])
    if sys.argv[2] == "--secrets":
        sys.stdout.write(secrets(env))
        sys.exit()
    for name in sys.argv[2:]:
        with open(name) as f:
            sys.stdout.write("---\n" + render(f.read(), env))
