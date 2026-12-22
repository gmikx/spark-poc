#!/usr/bin/env bash
# Zarządzanie stosem na serwerze (odpowiednik demo.sh dla instalacji "na stałe"):
# JupyterHub + LDAP + NFS + Spark + Cassandra + Neo4j + dashboard.
#
#   ./stack.sh up          zbuduj obrazy i uruchom stos (pierwsze uruchomienie, po zmianie kodu)
#   ./stack.sh start       uruchom zatrzymany stos (bez budowania)
#   ./stack.sh stop        zatrzymaj stos i sesje studentów; dane (wolumeny) zostają
#   ./stack.sh restart     stop + start
#   ./stack.sh status      stan kontenerów, workerów Sparka i sesji studentów
#   ./stack.sh logs [usługa]   logi (na żywo)
#   ./stack.sh down        usuń kontenery i sieć (wolumeny z danymi zostają)
#   ./stack.sh cassandra-rename   zmień nazwę klastra Cassandry na działającej bazie (dane zostają, krótka przerwa bazy)
#   ./stack.sh neo4j-rotate-password   nowe losowe hasło administratora Neo4j (konta studentów zostają; hub i bramka SSH są odtwarzane, więc sesje się kończą)
#
# Zestaw plików compose można zmienić w .env: STACK_FILES="compose.yaml compose.ldap.yaml compose.ldap-demo.yaml compose.ssh.yaml"
# (dodaj compose.cluster.yaml, żeby przyjmować dodatkowe node'y, compose.nfs.yaml dla symulowanego NFS; usuń compose.ssh.yaml, żeby pominąć bramkę SSH, usuń compose.ldap-demo.yaml przy prawdziwym LDAP-ie: LDAP_URI w .env; compose.kerberos.yaml włącza Kerberos dla HDFS, a compose.kerberos-ui.yaml interfejs NameNode dla administratorów przy Kerberosie, patrz README).
set -euo pipefail
cd "$(dirname "$0")/compose"
umask 002

[ -f .env ] || { echo "Brak pliku .env (skopiuj .env.example i ustaw własne hasła)."; exit 1; }
STACK_FILES=$(sed -n 's/^STACK_FILES=//p' .env | tail -1 | tr -d '"')
STACK_FILES=${STACK_FILES:-compose.yaml compose.ldap.yaml compose.ldap-demo.yaml compose.ssh.yaml}
FILES=(); for f in $STACK_FILES; do FILES+=(-f "$f"); done
DC=(docker compose "${FILES[@]}")
HAS_NFS=0; case " $STACK_FILES " in *" compose.nfs.yaml "*) HAS_NFS=1 ;; esac

remove_sessions() {
  local ids; ids=$(docker ps -aq --filter name=spark-user- || true)
  [ -z "$ids" ] || docker rm -f $ids >/dev/null
}

# Nazwa klastra Cassandry jest zapisana w jej danych i przy niezgodnej z konfiguracją baza odmawia startu (w pętli przy restart: always).
# Dlatego jeśli działająca baza ma inną nazwę niż skonfigurowana (CASSANDRA_CLUSTER_NAME), najpierw zmieniamy nazwę zapisaną w danych.
# Wywoływane przed każdym "up", więc zmiana nazwy w compose nie psuje wdrożenia. Nie restartuje bazy (robi to kolejny "up").
cassandra_sync_name() {
  local configured cid current pass new
  configured=$("${DC[@]}" config 2>/dev/null | sed -n 's/^ *CASSANDRA_CLUSTER_NAME: *//p' | head -1 | tr -d "\"'")
  [ -n "$configured" ] || return 0
  cid=$("${DC[@]}" ps -q cassandra 2>/dev/null | head -1)
  [ -n "$cid" ] || return 0
  current=$(docker exec "$cid" nodetool describecluster 2>/dev/null | sed -n 's/^[[:space:]]*Name: *//p' | head -1)
  { [ -n "$current" ] && [ "$current" != "$configured" ]; } || return 0
  echo "Cassandra: zmieniam zapisaną nazwę klastra '$current' -> '$configured'"
  pass=$(sed -n 's/^CASSANDRA_ADMIN_PASSWORD=//p' .env | tail -1 | tr -d '"')
  # hasło do pliku w kontenerze, nie w argumentach (ps na hoście widzi procesy kontenerów)
  printf '[PlainTextAuthProvider]\nusername = cassandra\npassword = %s\n' "${pass:-cassandra}" \
    | docker exec -i "$cid" sh -c 'umask 077; cat > /tmp/stack.cred'
  new=${configured//\'/\'\'}
  docker exec "$cid" cqlsh --credentials /tmp/stack.cred -e "UPDATE system.local SET cluster_name = '$new' WHERE key = 'local';" \
    || { docker exec "$cid" rm -f /tmp/stack.cred; return 1; }
  docker exec "$cid" rm -f /tmp/stack.cred
  docker exec "$cid" nodetool flush system
}

# Hasło administratora Neo4j zna tylko hub i bramka SSH (studenci mają własne konta), ale jeśli kiedyś trafiło do studentów
# (np. wspólne konto sprzed wdrożenia kont własnych), trzeba je zmienić. Hasła nie ma w argumentach (ps), tylko w stdin i środowisku.
neo4j_rotate_password() {
  local old new cid
  old=$(sed -n 's/^NEO4J_PASSWORD=//p' .env | tail -1 | tr -d '"'); old=${old:-pocpassword}
  cid=$("${DC[@]}" ps -q neo4j 2>/dev/null | head -1)
  [ -n "$cid" ] || { echo "Neo4j nie działa."; return 1; }
  new=$(openssl rand -hex 16)
  printf "ALTER CURRENT USER SET PASSWORD FROM '%s' TO '%s';\n" "$old" "$new" \
    | NEO4J_USERNAME=neo4j NEO4J_PASSWORD="$old" docker exec -i -e NEO4J_USERNAME -e NEO4J_PASSWORD "$cid" cypher-shell -d system >/dev/null \
    || { echo "Nie udało się zmienić hasła w Neo4j (zostaje stare)."; return 1; }
  # od tej chwili stare hasło nie działa, więc .env zapisujemy od razu (cat > zachowuje prawa pliku)
  { grep -v '^NEO4J_PASSWORD=' .env; echo "NEO4J_PASSWORD=$new"; } > .env.tmp && cat .env.tmp > .env && rm -f .env.tmp
  echo "Hasło administratora Neo4j zmienione, odtwarzam hub i bramkę SSH (sesje studentów kończą się)."
  "${DC[@]}" up -d --no-deps --wait --wait-timeout 300 jupyterhub ssh-gateway
}

bring_up() {
  # Wolumen NFS montuje demon Dockera przy tworzeniu kontenera, więc serwer NFS musi działać wcześniej.
  [ "$HAS_NFS" = 1 ] && "${DC[@]}" up -d nfs "$@" && sleep 5
  "${DC[@]}" up -d --wait --wait-timeout 600 "$@"
}

CMD=${1:-status}; shift || true
# Po przełączeniu na Kubernetesa (k8s/) te same katalogi danych obsługuje k3s: dwa stosy naraz uszkodziłyby HDFS i bazy.
case "$CMD" in
  up|start|restart|cassandra-rename|neo4j-rotate-password)
    if docker ps --format '{{.Names}}' | grep -qx "${K3S_NAME:-spark-k3s}"; then
      echo "Działa stos na Kubernetesie (k8s/stack.sh). Najpierw: k8s/stack.sh down"; exit 1
    fi ;;
esac
case "$CMD" in
  up)      cassandra_sync_name
           "${DC[@]}" build spark-master   # obraz spark-node jest bazą dla bramki SSH
           [ "$HAS_NFS" = 1 ] && "${DC[@]}" up -d --build nfs && sleep 5
           "${DC[@]}" up -d --build --wait --wait-timeout 900
           # sprzątanie po przebudowach: obrazy bez tagu i cache budowania starszy niż doba
           docker image prune -f >/dev/null; docker builder prune -f --filter until=24h >/dev/null ;;
  cassandra-rename)
           cassandra_sync_name
           "${DC[@]}" up -d --no-deps --wait --wait-timeout 600 cassandra
           docker exec "$("${DC[@]}" ps -q cassandra | head -1)" nodetool describecluster | sed -n 's/^[[:space:]]*Name: */Nazwa klastra Cassandry: /p' ;;
  neo4j-rotate-password)
           neo4j_rotate_password ;;
  start)   bring_up ;;
  stop)    remove_sessions; "${DC[@]}" stop ;;
  restart) remove_sessions; "${DC[@]}" stop; bring_up ;;
  down)    remove_sessions; "${DC[@]}" down --remove-orphans ;;
  logs)    "${DC[@]}" logs -f --tail=100 "$@" ;;
  status)
    "${DC[@]}" ps --format 'table {{.Service}}\t{{.Status}}\t{{.Ports}}'
    echo
    users=$(docker ps --filter name=spark-user- --format '{{.Names}}' | sed 's/spark-user-//' | paste -sd, -)
    echo "Sesje studentów: ${users:-brak}"
    if workers=$(curl -fsS -m 5 localhost:8080/json/ 2>/dev/null); then
      echo "$workers" | python3 -c 'import sys, json
d = json.load(sys.stdin)
print("Spark master:", d["status"], "| rdzenie %s/%s" % (d["coresused"], d["cores"]))
for w in d["workers"]:
    print("  worker %s %s, rdzenie %s/%s" % (w["host"], w["state"], w["coresused"], w["cores"]))'
    else
      echo "Spark master: niedostępny"
    fi
    for p in 8000:JupyterHub 8088:dashboard; do
      code=$(curl -s -o /dev/null -w '%{http_code}' -m 5 "localhost:${p%%:*}/" || true)
      echo "${p#*:}: HTTP $code"
    done ;;
  *) sed -n '2,15p' "$0" | sed 's/^# \{0,1\}//'; exit 1 ;;
esac
