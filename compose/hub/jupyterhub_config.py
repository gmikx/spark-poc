import os

c = get_config()  # noqa: F821

c.JupyterHub.bind_url = "http://:8000"
c.JupyterHub.hub_ip = "0.0.0.0"
c.JupyterHub.hub_connect_ip = "jupyterhub"
c.JupyterHub.cookie_secret_file = "/srv/jupyterhub/cookie_secret"
# /hub/metrics dla Prometheusa bez tokenu (dostępne tylko w sieci Dockera; nginx go nie przekazuje na zewnątrz)
c.JupyterHub.authenticate_prometheus = False
c.JupyterHub.db_url = "sqlite:////srv/jupyterhub/jupyterhub.sqlite"

AUTH_MODE = os.environ.get("AUTH_MODE", "dummy")

if AUTH_MODE == "ldap":
    from ldapauthenticator import LDAPAuthenticator

    import sys

    sys.path.insert(0, "/etc/jupyterhub")
    from spark_provision import group_members

    ACCESS_GROUP = os.environ.get("ACCESS_GROUP", "sparkusers")
    GROUP_FILE = os.environ.get("ACCESS_GROUP_FILE", "/host-etc/group")

    class LocalAuthzLDAPAuthenticator(LDAPAuthenticator):
        """LDAP służy tylko do uwierzytelnienia (login i hasło). O dostępie decyduje grupa
        ACCESS_GROUP na serwerze (plik group hosta, czytany przy każdym logowaniu), więc
        zmiana członkostwa (np. usermod -aG) działa bez restartu huba.
        Administratorzy są dopuszczeni zawsze."""

        async def check_allowed(self, username, auth_model):
            if username in self.admin_users or username in group_members(GROUP_FILE, ACCESS_GROUP):
                return True
            self.log.info("Logowanie %s odrzucone: brak w grupie %s", username, ACCESS_GROUP)
            return False

    import ssl
    from urllib.parse import urlparse

    base_dn = os.environ["LDAP_BASE_DN"]
    LDAP_URI = urlparse(os.environ["LDAP_URI"])
    LDAP_TLS = LDAP_URI.scheme == "ldaps"
    LDAP_PORT = LDAP_URI.port or (636 if LDAP_TLS else 389)
    # puste LDAP_USER_SEARCH_BASE: DN użytkownika z szablonu (uid=<login>,ou=people,<base>), jak w symulacji;
    # ustawione: DN jest wyszukiwany (użytkownicy w wielu gałęziach, np. o=Stud, o=Staff)
    USER_SEARCH_BASE = os.environ.get("LDAP_USER_SEARCH_BASE", "")
    TLS_REQCERT = os.environ.get("LDAP_TLS_REQCERT", "demand")
    LDAP_CA_FILE = "/etc/jupyterhub/ldap-ca.pem" if os.environ.get("LDAP_CA_FILE") else None

    def tls_kwargs():
        if TLS_REQCERT in ("allow", "never"):
            return {"validate": ssl.CERT_NONE}
        return {"validate": ssl.CERT_REQUIRED, "ca_certs_file": LDAP_CA_FILE} if LDAP_CA_FILE else {}

    c.JupyterHub.authenticator_class = LocalAuthzLDAPAuthenticator
    c.LDAPAuthenticator.server_address = LDAP_URI.hostname
    c.LDAPAuthenticator.server_port = LDAP_PORT
    c.LDAPAuthenticator.valid_username_regex = r"^[a-z0-9][.a-z0-9_-]*$"
    c.LDAPAuthenticator.tls_strategy = "on_connect" if LDAP_TLS else "insecure"
    c.LDAPAuthenticator.tls_kwargs = tls_kwargs()
    if USER_SEARCH_BASE:
        c.LDAPAuthenticator.lookup_dn = True
        c.LDAPAuthenticator.user_search_base = USER_SEARCH_BASE
        c.LDAPAuthenticator.user_attribute = "uid"
        c.LDAPAuthenticator.lookup_dn_user_dn_attribute = "uid"
        c.LDAPAuthenticator.lookup_dn_search_user = os.environ.get("LDAP_BIND_DN", "")
        c.LDAPAuthenticator.lookup_dn_search_password = os.environ.get("LDAP_BIND_PASSWORD", "")
    else:
        c.LDAPAuthenticator.bind_dn_template = [f"uid={{username}},ou=people,{base_dn}"]
    c.Authenticator.admin_users = set(os.environ["HUB_ADMINS"].split(","))
else:
    c.JupyterHub.authenticator_class = "dummy"
    c.DummyAuthenticator.password = os.environ["POC_PASSWORD"]
    c.Authenticator.allowed_users = set(os.environ["POC_USERS"].split(","))
    c.Authenticator.admin_users = set(os.environ["POC_ADMINS"].split(","))

c.JupyterHub.spawner_class = "dockerspawner.DockerSpawner"
c.DockerSpawner.image = os.environ["SINGLEUSER_IMAGE"]
c.DockerSpawner.network_name = os.environ["DOCKER_NETWORK"]
c.DockerSpawner.use_internal_ip = True
c.DockerSpawner.remove = True
c.DockerSpawner.name_template = "spark-user-{username}"
c.DockerSpawner.cmd = [
    "bash", "-c",
    "export SPARK_LOCAL_HOSTNAME=$(hostname -i | awk '{print $1}'); "
    # Kerberos (tylko z nakładką compose.kerberos.yaml): konfiguracja Sparka, pierwszy bilet i pętla odnawiania w tle
    "[ -r /usr/local/bin/spark-krb-session ] && . /usr/local/bin/spark-krb-session; "
    # ~/przyklady zarządzamy my: pliki z obrazu wracają tam przy każdym starcie sesji (zmiany studenta nie są zachowywane);
    # kopiujemy tylko różniące się, żeby nie ruszać daty niezmienionych. Błędy kopiowania zostają widoczne w logu kontenera
    "mkdir -p \"$HOME/przyklady\"; for f in /opt/spark-examples/*; do "
    "cmp -s \"$f\" \"$HOME/przyklady/${f##*/}\" || cp -f \"$f\" \"$HOME/przyklady/\"; done; "
    # pusty ~/.zshrc wyłącza kreator zsh-newuser-install (i jest miejscem na własne ustawienia)
    "[ -e \"$HOME/.zshrc\" ] || echo '# własne ustawienia zsh (wspólna konfiguracja: /etc/zsh/zshrc)' > \"$HOME/.zshrc\"; "
    "exec jupyterhub-singleuser \"$@\"", "--",
]
c.DockerSpawner.notebook_dir = "/home/jovyan/work"
c.DockerSpawner.volumes = {
    "spark-home-{username}": "/home/jovyan/work",
    "spark_shared-data": {"bind": "/home/jovyan/shared", "mode": "ro"},
}
c.DockerSpawner.extra_host_config = {"log_config": {"type": "json-file", "config": {"max-size": "10m", "max-file": "3"}}}
if os.environ.get("KRB_REALM"):
    # Kerberos: pusta domena wyszukiwania, żeby SPNEGO (WebHDFS/HttpFS) nie kanonizowało nazw usług do FQDN z domeną hosta
    c.DockerSpawner.extra_host_config["dns_search"] = ["."]
c.DockerSpawner.mem_limit = os.environ["USER_MEM_LIMIT"]
c.DockerSpawner.cpu_limit = float(os.environ["USER_CPU_LIMIT"])
c.DockerSpawner.environment = {
    "CASSANDRA_HOST": "cassandra",
    "NEO4J_URI": "bolt://neo4j:7687",
    "NEO4J_USER": "neo4j",
    "NEO4J_PASSWORD": os.environ.get("NEO4J_PASSWORD", "pocpassword"),
}


def loadtest_identity(login):
    """Konta testu obciążeniowego (k8s/loadtest.py) nie istnieją w LDAP-ie. Wyjątek działa tylko, gdy test zapisał plik znacznika
    (z terminem ważności), i tylko dla nazw obcNN z uid z zakresu testowego, więc nie pozwala podszyć się pod prawdziwe konto."""
    import json
    import re
    import time

    match = re.fullmatch(r"obc(\d\d)", login)
    if not KUBE or not match:
        return None
    try:
        with open("/srv/jupyterhub/loadtest.json") as f:
            marker = json.load(f)
    except (OSError, ValueError):
        return None
    if marker.get("expires", 0) < time.time() or login not in marker.get("users", []):
        return None
    uid = 65100 + int(match.group(1))
    return uid, uid, f"/home/obciazenie/{login}", "/bin/bash"


def ldap_identity(login):
    from ldap3 import Connection, Server, Tls
    from ldap3.utils.conv import escape_filter_chars
    bind_dn = os.environ.get("LDAP_BIND_DN") or None
    conn = Connection(
        Server(
            LDAP_URI.hostname,
            port=LDAP_PORT,
            use_ssl=LDAP_TLS,
            tls=Tls(**tls_kwargs()) if LDAP_TLS else None,
        ),
        user=bind_dn,
        password=os.environ.get("LDAP_BIND_PASSWORD") if bind_dn else None,
        auto_bind=True,
    )
    conn.search(
        USER_SEARCH_BASE or f"ou=people,{os.environ['LDAP_BASE_DN']}",
        f"(uid={escape_filter_chars(login)})",
        attributes=["uidNumber", "gidNumber", "homeDirectory", "loginShell"],
    )
    entry = conn.entries[0]
    uid, gid, home = int(entry.uidNumber.value), int(entry.gidNumber.value), entry.homeDirectory.value

    shell = entry.loginShell.value if "loginShell" in entry else "/bin/bash"
    return uid, gid, home, shell


def ldap_identity_hook(spawner):
    uid, gid, home, shell = loadtest_identity(spawner.user.name) or ldap_identity(spawner.user.name)
    if not os.path.isdir(home):
        try:
            os.makedirs(home)
            os.chmod(home, 0o755)
            os.chown(home, uid, gid)
        except OSError as e:
            raise RuntimeError(
                f"Katalog domowy {home} nie istnieje i nie mozna go utworzyc: {e}"
            ) from e
    passwd_file = f"/nss/{spawner.user.name}.passwd"
    group_file = f"/nss/{spawner.user.name}.group"
    with open(passwd_file, "w") as f:
        f.write(f"{spawner.user.name}:x:{uid}:{gid}::{home}:{shell}\n")
    with open(group_file, "w") as f:
        f.write(f"g{gid}:x:{gid}:\n")
    spawner.extra_create_kwargs = {"user": f"{uid}:{gid}", "working_dir": home,
                                  "hostname": os.environ.get("STUDENT_HOSTNAME", "spark0")}
    spawner.notebook_dir = home
    spawner.environment = {
        **spawner.environment,
        "HOME": home,
        "USER": spawner.user.name,
        "LD_PRELOAD": "libnss_wrapper.so",
        "NSS_WRAPPER_PASSWD": passwd_file,
        "NSS_WRAPPER_GROUP": group_file,
        "SPARK_LOCAL_DIRS": "/tmp",
    }


def account_hook(spawner):
    import sys

    sys.path.insert(0, "/etc/jupyterhub")
    import spark_provision as prov

    role, password = prov.ensure_cassandra_account(spawner.user.name)
    try:
        prov.ensure_hdfs_home(spawner.user.name)
    except Exception as e:  # brak HDFS nie blokuje logowania, tylko praca z plikami na klastrze
        spawner.log.warning("HDFS: nie udalo sie przygotowac katalogu uzytkownika %s: %s", spawner.user.name, e)
    try:
        prov.ensure_neo4j_account(spawner.user.name)
    except Exception as e:  # brak Neo4j nie blokuje logowania, tylko zapytania do grafu
        spawner.log.warning("Neo4j: nie udalo sie przygotowac konta uzytkownika %s: %s", spawner.user.name, e)
    neo4j_user, neo4j_password = prov.neo4j_credentials(spawner.user.name)
    uid, gid = (int(x) for x in spawner.extra_create_kwargs["user"].split(":"))
    prov.write_connection_file(spawner.environment["HOME"], uid, gid, spawner.user.name)
    try:
        prov.ensure_krb_principal(spawner.user.name, spawner.environment["HOME"], uid, gid)
    except Exception as e:  # brak KDC nie blokuje logowania, tylko dostęp do HDFS (pętla odnawiania w sesji ponowi próbę po pojawieniu się keytabu)
        spawner.log.error("Kerberos: nie udalo sie przygotowac konta uzytkownika %s: %s", spawner.user.name, e)

    spawner.environment = {
        **spawner.environment,
        "CASSANDRA_USER": role,
        "CASSANDRA_PASSWORD": password,
        "CASSANDRA_KEYSPACE": role,
        "NEO4J_USER": neo4j_user,
        "NEO4J_PASSWORD": neo4j_password,
        "NEO4J_GRAPH_PREFIX": role + "_",
        "HADOOP_USER_NAME": spawner.user.name,
    }


def pre_spawn(spawner):
    ldap_identity_hook(spawner)
    account_hook(spawner)


KUBE = os.environ.get("SPAWNER") == "kube"

if AUTH_MODE == "ldap" and not KUBE:
    c.DockerSpawner.volumes = {
        os.environ.get("HOMES_VOLUME", "spark_homes"): "/home",
        "spark_nss": {"bind": "/nss", "mode": "ro"},
        "spark_shared-data": {"bind": "/shared", "mode": "ro"},
    }
    c.Spawner.pre_spawn_hook = pre_spawn

# Kerberos dla HDFS (nakładka compose.kerberos.yaml ustawia KRB_REALM w hubie): sesje dostają publiczną konfigurację klienta (krb5.conf, XInclude Hadoopa)
if os.environ.get("KRB_REALM"):
    c.DockerSpawner.volumes = {**c.DockerSpawner.volumes, os.environ.get("KRB_CONF_VOLUME", "spark_krb-conf"): {"bind": "/etc/krb5", "mode": "ro"}}
    c.DockerSpawner.environment = {**c.DockerSpawner.environment, "SPARK_KRB_RENEW_INTERVAL": os.environ.get("KRB_RENEW_INTERVAL", "1800")}

c.Spawner.default_url = "/lab"
c.Spawner.start_timeout = 120
c.Spawner.http_timeout = 120

IDLE_TIMEOUT = os.environ.get("USER_IDLE_TIMEOUT", "3600")
KERNEL_IDLE_TIMEOUT = os.environ.get("KERNEL_IDLE_TIMEOUT", "1800")

c.Spawner.args = [
    f"--MappingKernelManager.cull_idle_timeout={KERNEL_IDLE_TIMEOUT}",
    "--MappingKernelManager.cull_interval=120",
    "--MappingKernelManager.cull_connected=True",
]

c.JupyterHub.services = [
    {
        "name": "idle-culler",
        "command": ["python3", "-m", "jupyterhub_idle_culler", f"--timeout={IDLE_TIMEOUT}", "--cull-every=120"],
    }
]
c.JupyterHub.load_roles = [
    {
        "name": "idle-culler",
        "scopes": ["list:users", "read:users:activity", "read:servers", "delete:servers"],
        "services": ["idle-culler"],
    }
]


# Ostatnie wylogowanie użytkownika zatrzymuje jego serwer. Wylogowanie z jednej z kilku
# przeglądarek go nie rusza: "inne sesje" to niewygasłe tokeny sesji OAuth tego użytkownika
# (powstają przy wejściu na serwer notebooka i są kasowane przy wylogowaniu danej sesji).
# Gdy serwer jest w trakcie startu, jest zatrzymywany zaraz po jego zakończeniu.
import asyncio  # noqa: E402
from datetime import datetime  # noqa: E402

from jupyterhub import orm  # noqa: E402
from jupyterhub.handlers.login import LogoutHandler  # noqa: E402


async def _stop_after_logout(handler, user, name, spawner):
    try:
        if spawner.pending == "spawn" and getattr(spawner, "_spawn_future", None):
            try:
                await spawner._spawn_future
            except Exception:
                pass
        if spawner.active and not spawner.pending:
            await handler.stop_single_user(user, name)
    except Exception:
        handler.log.exception("Nie udalo sie zatrzymac serwera %s po wylogowaniu", user.name)


async def _handle_logout(self):
    user = self.current_user
    if not user:
        return
    now = datetime.utcnow()
    others = (
        self.db.query(orm.APIToken)
        .filter(orm.APIToken.user_id == user.id, orm.APIToken.session_id.isnot(None))
        .filter((orm.APIToken.expires_at.is_(None)) | (orm.APIToken.expires_at > now))
        .count()
    )
    if others:
        self.log.info("Wylogowanie %s: zostaly inne sesje (%s), serwer dziala dalej", user.name, others)
        return
    for name, spawner in user.spawners.items():
        if spawner.active:
            self.log.info("Ostatnie wylogowanie %s: zatrzymuje serwer", user.name)
            asyncio.ensure_future(_stop_after_logout(self, user, name, spawner))


LogoutHandler.handle_logout = _handle_logout


# --- Kubernetes (k8s/): sesje jako pody w przestrzeniach nazw studentów zamiast kontenerów Dockera ---
if KUBE:
    import sys

    sys.path.insert(0, "/etc/jupyterhub")
    import k8s_student as k8s

    c.JupyterHub.spawner_class = "kubespawner.KubeSpawner"
    c.KubeSpawner.image = k8s.IMAGE
    c.KubeSpawner.image_pull_policy = "Never"
    c.KubeSpawner.pod_name_template = "session"  # jedna sesja na studenta; nazwa trafia do konfiguracji Sparka
    c.KubeSpawner.service_account = "notebook"
    c.KubeSpawner.automount_service_account_token = True  # sterownik Sparka tworzy executory
    c.KubeSpawner.cmd = c.DockerSpawner.cmd
    c.KubeSpawner.delete_stopped_pods = True
    c.KubeSpawner.enable_user_namespaces = False
    c.KubeSpawner.storage_pvc_ensure = False
    c.KubeSpawner.mem_limit = os.environ["USER_MEM_LIMIT"]
    c.KubeSpawner.mem_guarantee = os.environ.get("USER_MEM_GUARANTEE", "512M")
    c.KubeSpawner.cpu_limit = float(os.environ["USER_CPU_LIMIT"])
    c.KubeSpawner.cpu_guarantee = 0.25
    c.KubeSpawner.common_labels = {"app": "session"}
    c.KubeSpawner.environment = {**c.DockerSpawner.environment, "SPARK_KRB_RENEW_INTERVAL": os.environ.get("KRB_RENEW_INTERVAL", "1800")}
    c.KubeSpawner.extra_pod_config = {
        "enableServiceLinks": False,
        "dnsConfig": k8s.dns_config(),
        "hostname": os.environ.get("STUDENT_HOSTNAME", "spark0"),
    }
    # pierwszy bilet Kerberosa jest pobierany przy starcie: czekamy, aż KDC przyjmie połączenie z nowego poda (opóźnienie NetworkPolicy)
    c.KubeSpawner.init_containers = [{
        "name": "wait-for-kdc", "image": k8s.IMAGE, "imagePullPolicy": "Never",
        "command": ["bash", "-c", "for i in $(seq 120); do (exec 3<>/dev/tcp/kdc/88) 2>/dev/null && exit 0; sleep 0.5; done; exit 0"],
        "securityContext": k8s.CONTAINER_SECURITY,
        "resources": {"requests": {"cpu": "50m", "memory": "32Mi"}, "limits": {"memory": "64Mi"}},
    }]

    from concurrent.futures import ThreadPoolExecutor
    from types import SimpleNamespace

    provisioning = ThreadPoolExecutor(max_workers=8, thread_name_prefix="konta")

    def prepare_student(spawner):
        """Wszystko, co blokuje (LDAP, konta w bazach, Kerberos, zasoby klastra). Działa w osobnym wątku na kopii danych spawnera."""
        login = spawner.user.name
        if AUTH_MODE != "ldap":
            raise RuntimeError("Kubernetes: obsługiwane jest tylko logowanie przez LDAP")
        ldap_identity_hook(spawner)
        account_hook(spawner)
        uid, gid = (int(x) for x in spawner.extra_create_kwargs["user"].split(":"))
        home = spawner.environment["HOME"]
        ns = k8s.ensure_namespace(login, uid, gid)
        k8s.ensure_config(ns, uid, gid)
        k8s.ensure_volume(ns, "home", k8s.node_path(home))
        k8s.ensure_volume(ns, "shared", os.environ.get("NODE_DATA_DIR", "/data") + "/shared-data")
        with open(f"/nss/{login}.passwd") as p, open(f"/nss/{login}.group") as g:
            k8s.apply({"apiVersion": "v1", "kind": "ConfigMap", "metadata": k8s.meta("nss", ns), "data": {"passwd": p.read(), "group": g.read()}})
        return ns, uid, gid, home

    async def kube_pre_spawn(spawner):
        # w wątku głównym huba zostają tylko zmiany w obiekcie spawnera; bez tego każdy start zamrażał huba na kilka sekund.
        # Wątek dostaje zwykłe obiekty zamiast spawnera: baza huba (SQLite) nie pozwala na dostęp z innego wątku
        draft = SimpleNamespace(user=SimpleNamespace(name=spawner.user.name), log=spawner.log, environment=dict(spawner.environment))
        ns, uid, gid, home = await asyncio.get_running_loop().run_in_executor(provisioning, prepare_student, draft)
        spawner.notebook_dir = draft.notebook_dir
        spawner.environment = draft.environment
        spawner.namespace = ns
        spawner.uid, spawner.gid = uid, gid
        spawner.container_security_context = k8s.CONTAINER_SECURITY
        spawner.pod_security_context = k8s.pod_security(uid, gid)  # także dla kontenera startowego (obraz ma użytkownika podanego nazwą)
        spawner.working_dir = home
        spawner.environment = {**spawner.environment, "NSS_WRAPPER_PASSWD": "/etc/nss-student/passwd",
                               "NSS_WRAPPER_GROUP": "/etc/nss-student/group"}
        spawner.volumes = [
            {"name": "home", "persistentVolumeClaim": {"claimName": "home"}},
            {"name": "shared", "persistentVolumeClaim": {"claimName": "shared", "readOnly": True}},
            {"name": "krb-conf", "configMap": {"name": "krb-conf"}},
            {"name": "nss", "configMap": {"name": "nss"}},
        ]
        spawner.volume_mounts = [
            {"name": "home", "mountPath": home},
            {"name": "shared", "mountPath": "/shared", "readOnly": True},
            {"name": "krb-conf", "mountPath": "/etc/krb5", "readOnly": True},
            {"name": "nss", "mountPath": "/etc/nss-student", "readOnly": True},
        ]

    c.Spawner.pre_spawn_hook = kube_pre_spawn
    c.Spawner.start_timeout = 300
