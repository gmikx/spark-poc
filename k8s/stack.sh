#!/usr/bin/env bash
# Stos na Kubernetesie (k3s w kontenerze Dockera). Odpowiednik ../stack.sh dla Compose; korzysta z tego samego pliku .env i katalogów danych.
#
#   ./stack.sh up          zbuduj obrazy, uruchom k3s i stos (pierwsze uruchomienie, po zmianie kodu)
#   ./stack.sh start|stop  uruchom / zatrzymaj (dane zostają; stop kończy sesje studentów)
#   ./stack.sh status      stan usług i sesji
#   ./stack.sh logs <usługa>
#   ./stack.sh down        usuń klaster (dane w katalogu danych zostają)
#   ./stack.sh kubectl ... polecenie kubectl w klastrze
#   ./stack.sh loadtest [N] test obciążeniowy k6 z N studentami testowymi (wyniki w Grafanie)
#
# Zmienne: ENV_FILE (domyślnie ../compose/.env), K8S_DATA (katalog lub wolumen Dockera z danymi; domyślnie DATA_DIR z .env),
# K3S_STORE (obrazy i stan k3s), PORT_BASE (przesunięcie portów na hoście, np. 10000 do testów obok działającego stosu).
# k3s działa jako kontener UPRZYWILEJOWANY (w praktyce root na hoście).
set -euo pipefail
cd "$(dirname "$0")"
umask 002   # jak ../stack.sh: prawa plików w obrazach nie mogą zależeć od umask użytkownika
ENV_FILE=$(cd "$(dirname "${ENV_FILE:-../compose/.env}")" && pwd)/$(basename "${ENV_FILE:-../compose/.env}")
[ -f "$ENV_FILE" ] || { echo "Brak pliku $ENV_FILE"; exit 1; }
envv() { local v; v=$(sed -n "s/^$1=//p" "$ENV_FILE" | tail -1 | tr -d '"'); echo "${v:-${2:-}}"; }

NAME=${K3S_NAME:-spark-k3s}
K3S_IMAGE=${K3S_IMAGE:-rancher/k3s:v1.32.9-k3s1}
DATA=${K8S_DATA:-$(envv DATA_DIR spark-k8s-data)}
K3S_STORE=${K3S_STORE:-$( [[ $DATA == /* ]] && echo "$DATA/k3s" || echo spark-k8s-store )}
HOST_ETC=$(envv HOST_ETC_DIR ./access/demo-etc)
[[ $HOST_ETC == /* ]] || HOST_ETC=$(cd ../compose && cd "$HOST_ETC" && pwd)
LDAP_URI=$(envv LDAP_URI ldap://openldap)
PORT_BASE=${PORT_BASE:-0}
BIND=$(envv BIND_ADDR 0.0.0.0)
# pamięć i rdzenie, których pody studentów nie mogą zająć (usługi platformy nie mają sztywnych rezerwacji): na dużym serwerze więcej
TOTAL_GB=$(( $(docker info --format '{{.MemTotal}}') / 1073741824 ))
RESERVED_MEMORY=$(envv K8S_RESERVED_MEMORY "$( ((TOTAL_GB > 48)) && echo 24Gi || echo 512Mi )")
RESERVED_CPU=$(envv K8S_RESERVED_CPU 500m)   # rdzenie dla usług rezerwują same manifesty
WEB_BIND=${WEB_BIND_ADDR:-$(envv WEB_BIND_ADDR 127.0.0.1)}
SSH_BIND=${SSH_BIND_ADDR:-$(envv SSH_BIND_ADDR "$BIND")}

COMPOSE=(docker compose -p spark --env-file "$ENV_FILE" --project-directory ../compose)
for f in compose.yaml compose.ldap.yaml compose.ssh.yaml compose.proxy.yaml compose.hdfs.yaml compose.monitoring.yaml compose.kerberos.yaml compose.kerberos-ui.yaml; do
  COMPOSE+=(-f "../compose/$f")
done
BUILT=(spark/spark-node:latest spark/ssh-gateway:latest spark-jupyterhub:latest spark/hdfs:latest spark/kerberos:latest spark-admin-auth:latest
       spark-proxy:latest spark/prometheus:latest spark/grafana:latest spark/dashboard:latest spark/hdfs-ui:latest)
EXTERNAL=(cassandra:5.0 neo4j:5-community prom/node-exporter:v1.8.2 ghcr.io/headlamp-k8s/headlamp:v0.47.0 grafana/k6:2.4.0)
[ "$LDAP_URI" = ldap://openldap ] && EXTERNAL+=(osixia/openldap:1.5.0)

k() { docker exec -i "$NAME" kubectl "$@"; }
running() { docker ps --format '{{.Names}}' | grep -qx "$NAME"; }

build() {
  "${COMPOSE[@]}" build spark-master   # obraz spark-node jest bazą dla bramki SSH
  "${COMPOSE[@]}" build
}

start_cluster() {
  # system plików hosta dla node-exportera; Docker Desktop nie pozwala na propagację montowań
  local hostfs=ro,rslave
  [[ $(docker info --format '{{.OperatingSystem}}') != *"Docker Desktop"* ]] || hostfs=ro
  if ! docker ps -a --format '{{.Names}}' | grep -qx "$NAME"; then
    # tylko serwery DNS, bez domeny wyszukiwania hosta: kubelet dokładałby ją podom przed domeną usług i "namenode" czy "cassandra"
    # mogłyby wskazać obcą maszynę z tej domeny
    docker run --rm --entrypoint cat "$K3S_IMAGE" /etc/resolv.conf | grep '^nameserver' > resolv.conf
    docker run -d --name "$NAME" --hostname "$NAME" --privileged --restart unless-stopped --tmpfs /run --tmpfs /var/run \
      -v "$K3S_STORE:/var/lib/rancher/k3s" -v "$DATA:/data" -v "$HOST_ETC:/host-etc:ro" -v "/:/hostfs:$hostfs" \
      -p "$WEB_BIND:$((PORT_BASE + 80)):30080" -p "$WEB_BIND:$((PORT_BASE + 443)):30443" -p "$SSH_BIND:$((PORT_BASE + 2222)):30022" \
      -p "127.0.0.1:$((PORT_BASE + 8000)):30000" -p "127.0.0.1:$((PORT_BASE + 8088)):30088" -p "127.0.0.1:$((PORT_BASE + 9042)):30942" \
      -p "127.0.0.1:$((PORT_BASE + 7474)):30474" -p "127.0.0.1:$((PORT_BASE + 7687)):30687" \
      -v "$PWD/kubelet.yaml:/etc/spark-kubelet.yaml:ro" -v "$PWD/resolv.conf:/etc/spark-resolv.conf:ro" "$K3S_IMAGE" server --node-name spark-node --disable traefik --disable metrics-server --disable servicelb \
      --kubelet-arg=config=/etc/spark-kubelet.yaml --resolv-conf=/etc/spark-resolv.conf --kube-proxy-arg=conntrack-max-per-core=0 --kube-proxy-arg=conntrack-min=0 \
      --kubelet-arg=max-pods=500 --kube-controller-manager-arg=node-cidr-mask-size=22 \
      --kubelet-arg="system-reserved=cpu=$RESERVED_CPU,memory=$RESERVED_MEMORY" >/dev/null
  else
    docker start "$NAME" >/dev/null
  fi
  for _ in $(seq 90); do k get nodes 2>/dev/null | grep -q ' Ready' && return 0; sleep 2; done
  echo "k3s nie wystartował: docker logs $NAME"; return 1
}

# obrazy z Dockera do containerd w k3s (tylko zmienione; znaczniki wersji trzymamy w katalogu k3s)
import_images() {
  CHANGED=()
  local img id mark
  for img in "${BUILT[@]}"; do
    # ID obrazu zmienia się przy każdej przebudowie (znaczniki czasu), więc porównujemy same warstwy i konfigurację
    id=$(docker image inspect -f '{{json .}}' "$img" | python3 -c 'import sys,json,hashlib; d=json.load(sys.stdin); c=d["Config"]; c.pop("Labels",None); print(hashlib.sha256(json.dumps([d["RootFS"],c],sort_keys=True).encode()).hexdigest())')
    mark=/var/lib/rancher/k3s/imported/$(echo "$img" | tr '/:' '__')
    [ "$(docker exec "$NAME" cat "$mark" 2>/dev/null)" = "$id" ] && continue
    echo "import obrazu $img"
    docker save "$img" | docker exec -i "$NAME" ctr -n k8s.io images import - >/dev/null
    docker exec "$NAME" sh -c "mkdir -p /var/lib/rancher/k3s/imported && echo $id > $mark"
    CHANGED+=("$img")
  done
  # obrazy publiczne pobiera sam containerd (docker save obrazu wieloplatformowego nie daje się zaimportować)
  for img in "${EXTERNAL[@]}"; do
    case "$img" in *.*/*) id=$img ;; */*) id=docker.io/$img ;; *) id=docker.io/library/$img ;; esac
    docker exec "$NAME" crictl inspecti -q "$id" >/dev/null 2>&1 && continue
    echo "pobieram obraz $img"
    docker exec "$NAME" crictl pull "$id" >/dev/null
  done
}

apply() {
  local ns certs=../compose/proxy/certs
  docker exec "$NAME" mkdir -p /data/k8s/certs /data/homes /data/shared-data
  # klucz prywatny bywa czytelny tylko dla roota, więc kopiujemy go przez kontener pomocniczy, a nie "docker cp"
  if [ -f "$certs/tls.crt" ]; then
    docker run --rm --entrypoint sh -v "$(cd "$certs" && pwd):/from:ro" -v "$DATA:/to" spark/kerberos:latest -c 'cp /from/tls.crt /from/tls.key /to/k8s/certs/'
  fi
  python3 render.py "$ENV_FILE" manifests/00-base.yaml | k apply -f - >/dev/null
  python3 configs.py | k apply -f - >/dev/null
  python3 render.py "$ENV_FILE" --secrets | k apply -f - >/dev/null
  local files=(manifests/10-kerberos-hdfs.yaml manifests/20-databases.yaml manifests/30-hub-ssh-proxy.yaml manifests/40-monitoring.yaml)
  [ "$LDAP_URI" = ldap://openldap ] && files+=(manifests/05-ldap-demo.yaml)
  python3 render.py "$ENV_FILE" "${files[@]}" | k apply -f - >/dev/null
  # "stop" skaluje usługi do zera, a manifesty nie ustalają liczby replik
  for ns in spark spark-admin; do k -n "$ns" scale deploy --all --replicas=1 >/dev/null; done
}

wait_ready() {
  local ns d
  for ns in spark spark-admin; do
    for d in $(k -n "$ns" get deploy -o name); do
      k -n "$ns" rollout status "$d" --timeout="${1:-900s}" >/dev/null || { echo "Nie wstało: $ns/$d"; return 1; }
    done
  done
}

sessions() { k get pods -A -l app=session --no-headers -o custom-columns=N:.metadata.namespace 2>/dev/null | sed 's/^student-//' | paste -sd, -; }

case "${1:-status}" in
  up)
    build
    start_cluster
    import_images
    apply
    # pod z obrazem o tym samym znaczniku nie zmienia się sam: restartujemy, jeśli któryś zbudowany obraz się zmienił
    if [ ${#CHANGED[@]} -gt 0 ]; then
      for ns in spark spark-admin; do
        for d in $(k -n "$ns" get deploy -o name); do
          img=$(k -n "$ns" get "$d" -o jsonpath='{.spec.template.spec.containers[0].image}')
          case " ${CHANGED[*]} " in *" $img "*|*" $img:latest "*) k -n "$ns" rollout restart "$d" >/dev/null ;; esac
        done
      done
    fi
    wait_ready && echo "Stos działa." ;;
  apply) apply; wait_ready ;;
  start) start_cluster; apply; wait_ready && echo "Stos działa." ;;
  stop)
    if running; then
      k delete pods -A -l app=session --wait=true >/dev/null 2>&1 || true
      for ns in spark spark-admin; do k -n "$ns" scale deploy --all --replicas=0 >/dev/null; done
      for ns in spark spark-admin; do k -n "$ns" wait --for=delete pod -l app --timeout=120s >/dev/null 2>&1 || true; done
    fi
    docker stop "$NAME" >/dev/null ;;
  down) "$0" stop 2>/dev/null || true; docker rm -fv "$NAME" >/dev/null ;;
  status)
    running || { echo "k3s nie działa"; exit 1; }
    k get pods -n spark; k get pods -n spark-admin
    s=$(sessions); echo "Sesje studentów: ${s:-brak}"
    k get pods -A -l spark-role=executor --no-headers 2>/dev/null | awk '{n[$1]++} END {for (i in n) print "  executory " i ": " n[i]}'
    for p in $((PORT_BASE + 8000)):JupyterHub $((PORT_BASE + 8088)):dashboard; do
      echo "${p#*:}: HTTP $(curl -s -o /dev/null -w '%{http_code}' -m 5 "localhost:${p%%:*}/" || true)"
    done ;;
  logs) k -n "$(k get deploy -A --no-headers | awk -v n="$2" '$2==n{print $1}')" logs "deploy/$2" --all-containers --tail=200 ;;
  kubectl) shift; k "$@" ;;
  loadtest) shift; K3S_NAME="$NAME" PORT_BASE="$PORT_BASE" exec ./loadtest.py "$@" ;;
  *) sed -n '2,14p' "$0" | sed 's/^# \{0,1\}//'; exit 1 ;;
esac
