# Środowisko sesji SSH: Spark, Cassandra i Neo4j tak jak w notebookach.
export SPARK_HOME=/opt/spark
export PYSPARK_PYTHON=python3
export JAVA_HOME=/opt/java/openjdk
export PATH="$PATH:/opt/java/openjdk/bin:/opt/spark/bin"
export SPARK_LOCAL_HOSTNAME="$(hostname -i | awk '{print $1}')"
export SPARK_LOCAL_DIRS=/tmp
export CASSANDRA_HOST=cassandra
export NEO4J_URI=bolt://neo4j:7687
export HADOOP_USER_NAME="$(id -un)"
export HADOOP_CONF_DIR=/opt/spark/conf
# Kerberos (tylko z nakładką compose.kerberos.yaml): konfiguracja Sparka z ustawieniami Kerberosa; bilet i jego odnawianie zakłada spark-login
# Kubernetes (k8s/): własne ustawienia klastra użytkownika zapisane przy logowaniu przez spark-login
export SPARK_K8S_USER_CONF="$HOME/.config/spark/k8s-ssh.conf"
. /usr/local/bin/spark-krb-env
