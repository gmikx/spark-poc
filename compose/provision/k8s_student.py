"""Zasoby Kubernetesa jednego studenta: przestrzeń nazw, RBAC, reguły sieciowe, limity, konfiguracja Sparka i Kerberosa, woluminy domowe.

Wywoływane przez hub (przed startem sesji) i bramkę SSH (przy logowaniu). Używa wprost API klastra (bez dodatkowych bibliotek):
każdy zasób jest nakładany metodą server-side apply, więc kolejne wywołania są bezpieczne.
"""
import hashlib
import json
import os
import re
import ssl
import urllib.error
import urllib.request

SA_DIR = os.environ.get("K8S_SA_DIR", "/var/run/secrets/kubernetes.io/serviceaccount")
API = os.environ.get("K8S_API", "https://kubernetes.default.svc")
PLATFORM_NS = os.environ.get("PLATFORM_NAMESPACE", "spark")
IMAGE = os.environ.get("SINGLEUSER_IMAGE", "spark/spark-node:latest")
KRB_DIR = "/etc/krb5"

# (apiVersion, kind) -> ścieżka kolekcji
PATHS = {
    "Namespace": "/api/v1/namespaces",
    "PersistentVolume": "/api/v1/persistentvolumes",
    "ServiceAccount": "/api/v1/namespaces/{ns}/serviceaccounts",
    "ConfigMap": "/api/v1/namespaces/{ns}/configmaps",
    "Service": "/api/v1/namespaces/{ns}/services",
    "ResourceQuota": "/api/v1/namespaces/{ns}/resourcequotas",
    "PersistentVolumeClaim": "/api/v1/namespaces/{ns}/persistentvolumeclaims",
    "Role": "/apis/rbac.authorization.k8s.io/v1/namespaces/{ns}/roles",
    "RoleBinding": "/apis/rbac.authorization.k8s.io/v1/namespaces/{ns}/rolebindings",
    "NetworkPolicy": "/apis/networking.k8s.io/v1/namespaces/{ns}/networkpolicies",
}


def api(method, path, body=None, content_type="application/json"):
    with open(f"{SA_DIR}/token") as f:
        token = f.read()
    req = urllib.request.Request(API + path, method=method, data=json.dumps(body).encode() if body is not None else None,
                                 headers={"Authorization": "Bearer " + token, "Content-Type": content_type, "Accept": "application/json"})
    try:
        with urllib.request.urlopen(req, context=ssl.create_default_context(cafile=f"{SA_DIR}/ca.crt"), timeout=20) as r:
            return json.load(r)
    except urllib.error.HTTPError as e:
        raise RuntimeError(f"API Kubernetesa {method} {path}: {e.code} {e.read().decode()[:300]}") from None


def apply(obj):
    meta = obj["metadata"]
    path = PATHS[obj["kind"]].format(ns=meta.get("namespace", "")) + "/" + meta["name"] + "?fieldManager=spark&force=true"
    return api("PATCH", path, obj, "application/apply-patch+yaml")


def namespace_of(login):
    """student-<login>; znaki niedozwolone w nazwie przestrzeni zamieniamy na '-' i dodajemy skrót, żeby dwa loginy się nie zlały."""
    safe = re.sub(r"[^a-z0-9-]", "-", login).strip("-")
    if safe != login:
        safe += "-" + hashlib.sha256(login.encode()).hexdigest()[:6]
    return "student-" + safe


def dns_config():
    # "namenode", "kdc", "cassandra"... mają działać pod tymi samymi nazwami co w Compose (principale Kerberosa zawierają nazwy hostów)
    return {"searches": [f"{PLATFORM_NS}.svc.cluster.local"]}


def pod_security(uid, gid):
    return {"runAsNonRoot": True, "runAsUser": uid, "runAsGroup": gid, "seccompProfile": {"type": "RuntimeDefault"}}


CONTAINER_SECURITY = {"allowPrivilegeEscalation": False, "capabilities": {"drop": ["ALL"]}}


def executor_template(uid, gid, wait_for_driver):
    spec = {
        "automountServiceAccountToken": False,
        "enableServiceLinks": False,
        "securityContext": pod_security(uid, gid),
        "dnsConfig": dns_config(),
        "containers": [{"name": "spark-kubernetes-executor", "securityContext": CONTAINER_SECURITY,
                        "volumeMounts": [{"name": "krb-conf", "mountPath": KRB_DIR, "readOnly": True}]}],
        "volumes": [{"name": "krb-conf", "configMap": {"name": "krb-conf"}}],
    }
    if wait_for_driver:
        # NetworkPolicy obejmuje nowy pod dopiero po chwili, a executor łączy się ze sterownikiem tylko raz. Czekamy, aż sterownik
        # (dowolne jądro sesji, porty od 7078) będzie osiągalny
        script = ("for i in $(seq 120); do for p in $(seq 7078 7093); do (exec 3<>/dev/tcp/driver/$p) 2>/dev/null && exit 0; done; "
                  "sleep 0.5; done; exit 0")
        spec["initContainers"] = [{"name": "wait-for-driver", "image": IMAGE, "imagePullPolicy": "Never", "command": ["bash", "-c", script],
                                   "securityContext": CONTAINER_SECURITY,
                                   "resources": {"requests": {"cpu": "50m", "memory": "32Mi"}, "limits": {"memory": "64Mi"}}}]
    return {"apiVersion": "v1", "kind": "Pod", "spec": spec}


def spark_conf(ns, extra=()):
    """Ustawienia Sparka dopisywane do spark-defaults.conf (plik spark-krb.conf czytany przez sesję, kernel Scali i bramkę SSH)."""
    lines = [
        ("spark.master", "k8s://https://kubernetes.default.svc"),
        ("spark.submit.deployMode", "client"),
        ("spark.kubernetes.namespace", ns),
        ("spark.kubernetes.container.image", IMAGE),
        ("spark.kubernetes.container.image.pullPolicy", "Never"),
        ("spark.kubernetes.executor.podTemplateContainerName", "spark-kubernetes-executor"),
        ("spark.kubernetes.executor.request.cores", os.environ.get("EXECUTOR_CPU_REQUEST", "250m")),
        ("spark.executor.memory", os.environ.get("EXECUTOR_MEMORY", "1g")),
        # mniej niż w spark-defaults.conf (4): na jednej maszynie wielu studentów naraz dławiło procesor (test-obciazenie.py)
        ("spark.dynamicAllocation.maxExecutors", os.environ.get("EXECUTOR_MAX") or "2"),
        ("spark.authenticate", "true"),
        # Spark sam pobiera i odnawia tokeny delegacyjne HDFS z biletu w pamięci podręcznej i przekazuje je executorom
        ("spark.kerberos.renewal.credentials", "ccache"),
        ("spark.kerberos.access.hadoopFileSystems", "hdfs://namenode:8020"),
        *extra,
    ]
    return "".join(f"{k} {v}\n" for k, v in lines)


def krb_files():
    out = {}
    for name in ("krb5.conf", "hadoop-core.xml", "hadoop-hdfs.xml", "ca.pem"):
        with open(f"{KRB_DIR}/{name}") as f:
            out[name] = f.read()
    return out


def meta(name, ns=None, **labels):
    m = {"name": name}
    if ns:
        m["namespace"] = ns
    if labels:
        m["labels"] = labels
    return m


def ensure_namespace(login, uid, gid):
    ns = namespace_of(login)
    apply({"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": ns, "labels": {
        "spark/student": ns.removeprefix("student-"), "pod-security.kubernetes.io/enforce": "restricted"}}})
    apply({"apiVersion": "v1", "kind": "ServiceAccount", "metadata": meta("notebook", ns)})
    apply({"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "Role", "metadata": meta("spark-driver", ns), "rules": [
        {"apiGroups": [""], "resources": ["pods", "configmaps", "services", "persistentvolumeclaims"],
         "verbs": ["get", "list", "watch", "create", "update", "patch", "delete", "deletecollection"]}]})
    apply({"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "RoleBinding", "metadata": meta("spark-driver", ns),
           "subjects": [{"kind": "ServiceAccount", "name": "notebook", "namespace": ns}],
           "roleRef": {"apiGroup": "rbac.authorization.k8s.io", "kind": "Role", "name": "spark-driver"}})

    def from_platform(app):
        return {"namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": PLATFORM_NS}}, "podSelector": {"matchLabels": {"app": app}}}

    apply({"apiVersion": "networking.k8s.io/v1", "kind": "NetworkPolicy", "metadata": meta("ingress", ns), "spec": {
        "podSelector": {}, "policyTypes": ["Ingress"], "ingress": [
            {"from": [{"podSelector": {}}]},  # własne pody
            {"from": [from_platform("jupyterhub")]},
            {"from": [from_platform("ssh-gateway")]},  # sterownik uruchomiony przez SSH pobiera wyniki z executorów (chroni spark.authenticate)
        ]}})
    apply({"apiVersion": "v1", "kind": "ResourceQuota", "metadata": meta("limits", ns), "spec": {"hard": {
        "pods": os.environ.get("STUDENT_MAX_PODS", "10"), "requests.cpu": os.environ.get("STUDENT_MAX_CPU", "4"),
        "limits.memory": os.environ.get("STUDENT_MAX_MEMORY", "14Gi"), "persistentvolumeclaims": "2",
        "services": "8", "services.nodeports": "0", "services.loadbalancers": "0"}}})
    apply({"apiVersion": "v1", "kind": "Service", "metadata": meta("driver", ns), "spec": {
        "clusterIP": "None", "selector": {"app": "session"}, "ports": [{"port": 7078}]}})
    return ns


def ensure_config(ns, uid, gid):
    data = {**krb_files(), "spark-krb.conf": spark_conf(ns, [
        ("spark.kubernetes.driver.pod.name", "session"),
        ("spark.kubernetes.executor.podTemplateFile", f"{KRB_DIR}/executor.yaml"),
        ("spark.driver.port", "7078"),
        ("spark.driver.blockManager.port", "7100"),
    ]), "executor.yaml": json.dumps(executor_template(uid, gid, True)),
        # dla sterowników uruchamianych na bramce SSH (bez kontenera czekającego: port sterownika nie jest stały)
        "executor-ssh.yaml": json.dumps(executor_template(uid, gid, False))}
    apply({"apiVersion": "v1", "kind": "ConfigMap", "metadata": meta("krb-conf", ns), "data": data})


def ensure_volume(ns, claim, path, read_only=False):
    """Para PV/PVC na katalog węzła. PV jest przypięty do tej jednej przestrzeni (claimRef), więc student zobaczy tylko swój katalog:
    PersistentVolume może tworzyć tylko hub i bramka, a Pod Security "restricted" nie pozwala na hostPath w podach."""
    name = f"{ns}-{claim}"
    pv = apply({"apiVersion": "v1", "kind": "PersistentVolume", "metadata": meta(name), "spec": {
        "capacity": {"storage": "1Ti"}, "accessModes": ["ReadWriteMany"], "persistentVolumeReclaimPolicy": "Retain",
        "storageClassName": "", "claimRef": {"namespace": ns, "name": claim}, "hostPath": {"path": path, "type": "Directory"}}})
    if pv.get("status", {}).get("phase") == "Released":  # student usunął swój PVC: pozwalamy związać wolumen ponownie
        api("PATCH", f"/api/v1/persistentvolumes/{name}", {"spec": {"claimRef": {"uid": None, "resourceVersion": None}}},
            "application/merge-patch+json")
    apply({"apiVersion": "v1", "kind": "PersistentVolumeClaim", "metadata": meta(claim, ns), "spec": {
        "accessModes": ["ReadWriteMany"], "storageClassName": "", "volumeName": name, "resources": {"requests": {"storage": "1Ti"}}}})


def node_path(home):
    """Ścieżka katalogu domowego na węźle klastra: /home w kontenerach to <DANE>/homes na węźle."""
    real = os.path.normpath(home)
    if not real.startswith("/home/") or ".." in real.split("/"):
        raise ValueError(f"katalog domowy {home!r} poza /home")
    return os.environ.get("NODE_DATA_DIR", "/data") + "/homes/" + real[len("/home/"):]


def ssh_setup(login, uid, gid, home, write_private):
    """Sesja SSH: przestrzeń studenta, krótkotrwały token jego konta w klastrze i ustawienia Sparka w ~/.config/spark.
    write_private(nazwa, treść) zapisuje plik z prawami 0600 z uprawnieniami studenta."""
    ns = ensure_namespace(login, uid, gid)
    ensure_config(ns, uid, gid)
    token = api("POST", f"/api/v1/namespaces/{ns}/serviceaccounts/notebook/token",
                {"apiVersion": "authentication.k8s.io/v1", "kind": "TokenRequest", "spec": {"expirationSeconds": 86400}})["status"]["token"]
    cfg = os.path.join(home, ".config", "spark")
    write_private("k8s-token", token)
    write_private("executor-ssh.yaml", json.dumps(executor_template(uid, gid, False)))
    write_private("k8s-ssh.conf", spark_conf(ns, [
        ("spark.kubernetes.authenticate.caCertFile", "/etc/spark/k8s-ca.crt"),
        ("spark.kubernetes.authenticate.oauthTokenFile", f"{cfg}/k8s-token"),
        ("spark.kubernetes.executor.podTemplateFile", f"{cfg}/executor-ssh.yaml"),
    ]))
