#!/usr/bin/env bash
# Przeniesienie z Compose na Kubernetes. Dane w DATA_DIR (homes, HDFS, Cassandra, Neo4j, KDC, Prometheus) są używane bez kopiowania;
# ten skrypt przenosi to, co Compose trzymał w wolumenach Dockera: keytaby i certyfikaty usług, klucze hosta SSH i dane Grafany.
# Bez tego kadmin wygenerowałby nowe klucze i powrót do Compose by nie działał.
#
#   ./migrate.sh volumes <CEL>           wolumeny Compose -> <CEL>/k8s/...   (CEL = K8S_DATA, przy przełączeniu: DATA_DIR)
#   ./migrate.sh copy <DATA_DIR> <CEL>   kopia danych do testu na boku (<CEL> pusty); nie zmienia oryginału
set -euo pipefail
HELPER=${HELPER_IMAGE:-spark/kerberos:latest}   # dowolny obraz z cp; ten już mamy
# kopiowanie jako root w kontenerze: pliki należą do różnych użytkowników (bez sudo na hoście)
in_helper() { docker run --rm --entrypoint bash "$@"; }

volumes() {
  local dst=$1 v
  for v in namenode datanode datanode2 httpfs uiproxy hub ssh; do
    docker volume inspect "spark_krb-sec-$v" >/dev/null 2>&1 || { echo "brak wolumenu spark_krb-sec-$v (pomijam)"; continue; }
    in_helper -v "spark_krb-sec-$v:/from:ro" -v "$dst:/to" "$HELPER" -c "mkdir -p /to/k8s/krb/sec/$v && cp -a /from/. /to/k8s/krb/sec/$v/ && chmod 0755 /to/k8s/krb/sec/$v"
  done
  for v in ssh-hostkeys:ssh-hostkeys grafana-data:grafana-data; do
    docker volume inspect "spark_${v%:*}" >/dev/null 2>&1 || { echo "brak wolumenu spark_${v%:*} (pomijam)"; continue; }
    in_helper -v "spark_${v%:*}:/from:ro" -v "$dst:/to" "$HELPER" -c "mkdir -p /to/k8s/${v#*:} && cp -a /from/. /to/k8s/${v#*:}/"
  done
  echo "Wolumeny przeniesione do $dst/k8s"
}

copy() {
  local src=$1 dst=$2
  in_helper -v "$src:/from:ro" -v "$dst:/to" "$HELPER" -c '
    set -e
    [ -z "$(ls -A /to)" ] || { echo "katalog docelowy nie jest pusty"; exit 1; }
    for d in homes hdfs-name hdfs-data hdfs-data-2 cassandra-data neo4j-data kdc-data shared-data; do
      [ -d "/from/$d" ] && cp -a "/from/$d" "/to/$d"
    done
    du -sh /to/* 2>/dev/null'
}

case "${1:-}" in
  volumes) volumes "${2:?katalog docelowy}" ;;
  copy) copy "${2:?DATA_DIR}" "${3:?katalog docelowy}" ;;
  *) sed -n '2,7p' "$0" | sed 's/^# \{0,1\}//'; exit 1 ;;
esac
