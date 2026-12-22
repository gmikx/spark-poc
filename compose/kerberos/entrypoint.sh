#!/bin/bash
# Role: "kdc" (krb5kdc, port 88, sieć studentów) i "kadmin" (kadmind, port 749, tylko sieć administracyjna).
# Obie współdzielą bazę w /var/lib/krb5kdc. Rola kadmin inicjuje bazę, zakłada principale usługowe,
# zapisuje keytaby i klucze TLS do wolumenów poszczególnych usług (/secrets/<usługa>) oraz krb5.conf i CA do /krb5-conf.
set -euo pipefail
ROLE=${1:?rola: kdc|kadmin}
REALM=${KRB_REALM:?}
DB=/var/lib/krb5kdc
umask 077

write_conf() {
  cat > /etc/krb5.conf <<CONF
[libdefaults]
 default_realm = $REALM
 dns_lookup_realm = false
 dns_lookup_kdc = false
 dns_canonicalize_hostname = false
 # bez doklejania domeny wyszukiwania do krótkich nazw: usługi to "namenode", "httpfs" (tak są nazwane principale)
 qualify_shortname = ""
 rdns = false
 forwardable = true
 udp_preference_limit = 1
 ticket_lifetime = ${KRB_TICKET_LIFETIME:-24h}
 renew_lifetime = ${KRB_RENEW_LIFETIME:-7d}
 permitted_enctypes = aes256-cts-hmac-sha1-96 aes128-cts-hmac-sha1-96
 default_tkt_enctypes = aes256-cts-hmac-sha1-96 aes128-cts-hmac-sha1-96
 default_tgs_enctypes = aes256-cts-hmac-sha1-96 aes128-cts-hmac-sha1-96

[realms]
 $REALM = {
  kdc = kdc:88
  admin_server = kadmin:749
 }
CONF
  mkdir -p /etc/krb5kdc
  cat > /etc/krb5kdc/kdc.conf <<CONF
[kdcdefaults]
 kdc_ports = 88
 kdc_tcp_ports = 88

[realms]
 $REALM = {
  database_name = $DB/principal
  key_stash_file = $DB/.k5.$REALM
  acl_file = $DB/kadm5.acl
  max_life = ${KRB_TICKET_LIFETIME:-24h}
  max_renewable_life = ${KRB_RENEW_LIFETIME:-7d}
  supported_enctypes = aes256-cts-hmac-sha1-96:normal aes128-cts-hmac-sha1-96:normal
 }
CONF
}

# Konfiguracja Kerberosa dla klientów Hadoopa (dołączana przez XInclude z core-site.xml i hdfs-site.xml obrazu spark-node)
write_hadoop_client_conf() {
  mkdir -p /krb5-conf
  cat > /krb5-conf/hadoop-core.xml <<XML
<configuration>
  <property><name>hadoop.security.authentication</name><value>kerberos</value></property>
  <property><name>hadoop.rpc.protection</name><value>${HDFS_RPC_PROTECTION:-authentication}</value></property>
  <property><name>hadoop.kerberos.keytab.login.autorenewal.enabled</name><value>true</value></property>
</configuration>
XML
  cat > /krb5-conf/hadoop-hdfs.xml <<XML
<configuration>
  <property><name>dfs.namenode.kerberos.principal</name><value>nn/namenode@$REALM</value></property>
  <property><name>dfs.data.transfer.protection</name><value>${HDFS_DATA_PROTECTION:-authentication}</value></property>
  <property><name>dfs.block.access.token.enable</name><value>true</value></property>
</configuration>
XML
  # domyślne ustawienia Sparka dla sesji i bramki SSH przy włączonym Kerberosie (dołączane do spark-defaults.conf przez spark-krb-env;
  # bez nakładki tego pliku nie ma, więc spark-defaults.conf z obrazu zostaje bez zmian)
  # na Kubernetesie (SPARK_ON_K8S) tokeny rozdaje sam Spark, a ustawienia sesji składa k8s_student.py, więc plik jest pusty
  if [ -n "${SPARK_ON_K8S:-}" ]; then : > /krb5-conf/spark-krb.conf; else
  cat > /krb5-conf/spark-krb.conf <<CONF
spark.plugins                          KrbTokenPlugin
spark.krb.tokens.refreshInterval       ${KRB_TOKEN_REFRESH:-6h}
spark.krb.tokens.pollInterval          ${KRB_TOKEN_POLL:-10m}
spark.executor.extraJavaOptions        -XX:+DisableAttachMechanism
CONF
  fi
  chmod 0644 /krb5-conf/hadoop-*.xml /krb5-conf/spark-krb.conf
}

write_conf
mkdir -p "$DB"

case "$ROLE" in
kdc)
  # baza powstaje w roli kadmin; czekamy aż będzie gotowa
  until [ -f "$DB/.ready" ]; do sleep 1; done
  exec krb5kdc -n
  ;;
kadmin)
  rm -f "$DB/.ready"
  if [ ! -f "$DB/principal" ]; then
    kdb5_util create -s -r "$REALM" -P "${KRB_MASTER_PASSWORD:?}"
  fi
  # kadmin: kprov/* mogą zakładać i przekluczać tylko principale bez instancji (konta studentów), nie usługowe i administracyjne
  cat > "$DB/kadm5.acl" <<ACL
kprov/*@$REALM  ADMCEIL  */*@$REALM
kprov/*@$REALM  acimel   *@$REALM
ACL
  K="kadmin.local -q"
  has() { kadmin.local -q "getprinc $1" 2>/dev/null | grep -q "^Principal: $1"; }
  # principal + keytab w wolumenie usługi: tylko gdy keytabu jeszcze nie ma (ponowny start nie unieważnia działających kluczy)
  ensure_keytab() {  # usługa plik principal...
    local svc=$1 file=$2; shift 2
    mkdir -p "/secrets/$svc"
    chmod 0755 "/secrets/$svc"   # usługi nie-rootowe (ui-proxy) muszą wejść do katalogu; keytaby mają 0400
    [ -s "/secrets/$svc/$file" ] && return 0
    for p in "$@"; do
      has "$p@$REALM" || kadmin.local -q "addprinc -randkey $p@$REALM" >/dev/null
      kadmin.local -q "ktadd -k /secrets/$svc/$file $p@$REALM" >/dev/null
    done
    chmod 0400 "/secrets/$svc/$file"
  }
  for host in namenode datanode datanode2; do
    case $host in namenode) ensure_keytab namenode hdfs.keytab nn/namenode HTTP/namenode ;;
                  *)        ensure_keytab "$host" hdfs.keytab "dn/$host" "HTTP/$host" ;; esac
  done
  ensure_keytab httpfs hdfs.keytab httpfs/httpfs HTTP/httpfs
  # ui-proxy (interfejs NameNode dla administratorów): uwierzytelnia się w NameNode jako hdfsui/ui-proxy i podszywa się (doas) tylko pod zalogowanego administratora
  ensure_keytab uiproxy ui.keytab hdfsui/ui-proxy
  chown 65534:65534 /secrets/uiproxy/ui.keytab   # ui-proxy działa jako nobody
  # tożsamość administracyjna huba i bramki SSH: zakładanie kont (kprov) oraz superużytkownik HDFS (hdfsadm)
  ensure_keytab hub admin.keytab kprov/hub hdfsadm/hub
  ensure_keytab ssh admin.keytab kprov/ssh hdfsadm/ssh
  # CA i certyfikaty HTTPS dla NameNode i DataNode'ów (wymagane przy transferze danych SASL: dfs.http.policy=HTTPS_ONLY)
  if [ ! -f "$DB/ca.key" ]; then
    openssl req -x509 -newkey rsa:3072 -nodes -keyout "$DB/ca.key" -out "$DB/ca.pem" -days 3650 -subj "/CN=Spark HDFS CA" 2>/dev/null
  fi
  for host in namenode datanode datanode2; do
    [ -s "/secrets/$host/keystore.p12" ] && continue
    openssl req -newkey rsa:2048 -nodes -keyout "/tmp/$host.key" -out "/tmp/$host.csr" -subj "/CN=$host" 2>/dev/null
    printf 'subjectAltName=DNS:%s\nextendedKeyUsage=serverAuth\n' "$host" > "/tmp/$host.ext"
    openssl x509 -req -in "/tmp/$host.csr" -CA "$DB/ca.pem" -CAkey "$DB/ca.key" -CAcreateserial -out "/tmp/$host.crt" -days 3650 -extfile "/tmp/$host.ext" 2>/dev/null
    openssl pkcs12 -export -in "/tmp/$host.crt" -inkey "/tmp/$host.key" -certfile "$DB/ca.pem" -name "$host" \
      -keypbe PBE-SHA1-3DES -certpbe PBE-SHA1-3DES -macalg sha1 -out "/secrets/$host/keystore.p12" -passout "pass:${KRB_TLS_PASSWORD:?}"
    chmod 0400 "/secrets/$host/keystore.p12"; rm -f "/tmp/$host".*
  done
  # część publiczna (krb5.conf, CA) dla wszystkich klientów
  mkdir -p /krb5-conf && cp /etc/krb5.conf /krb5-conf/krb5.conf && cp "$DB/ca.pem" /krb5-conf/ca.pem && chmod 0755 /krb5-conf && chmod 0644 /krb5-conf/*
  write_hadoop_client_conf
  touch "$DB/.ready"
  exec kadmind -nofork
  ;;
esac
