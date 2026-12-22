"""Pomocnik baz dla notebooków i skryptów: połączenia z danymi z ~/.config/spark/connection.json.

    import sparkdb
    session = sparkdb.cassandra_session()      # sesja w Twoim keyspace Cassandry
    session.execute("SELECT * FROM tabela")
    opts = sparkdb.cassandra_options()         # opcje konektora Spark: spark.read.format("org.apache.spark.sql.cassandra").options(**opts, keyspace=..., table=...)

Sterownik Cassandry bez jawnego protokołu i polityki równoważenia wypisuje ostrzeżenia (próbuje wersji protokołu 66 i 65, zanim
zejdzie do 5, którą obsługuje nasz serwer). Tu podajemy je wprost, więc ostrzeżeń nie ma.
"""
import json
import os


def _cassandra_config():
    path = os.environ.get("SPARK_CONNECTION_FILE") or os.path.expanduser("~/.config/spark/connection.json")
    return json.load(open(path))["cassandra"]


def cassandra_session(keyspace=True):
    """Sesja Cassandry w Twoim keyspace (keyspace=False: bez wybranego keyspace). Zamknięcie: session.cluster.shutdown()."""
    from cassandra.auth import PlainTextAuthProvider
    from cassandra.cluster import EXEC_PROFILE_DEFAULT, Cluster, ExecutionProfile
    from cassandra.policies import RoundRobinPolicy

    c = _cassandra_config()
    cluster = Cluster(
        c["hosts"],
        port=c["port"],
        protocol_version=5,
        # domyślne 10 s to za mało dla CREATE TABLE, gdy wielu studentów zmienia schemat naraz (Cassandra robi to po kolei)
        execution_profiles={EXEC_PROFILE_DEFAULT: ExecutionProfile(load_balancing_policy=RoundRobinPolicy(), request_timeout=60)},
        auth_provider=PlainTextAuthProvider(c["user"], c["password"]),
    )
    return cluster.connect(c["keyspace"] if keyspace else None)


def cassandra_options():
    """Opcje konektora Spark Cassandra (host, użytkownik, hasło) z connection.json; keyspace i table podaj osobno."""
    c = _cassandra_config()
    return {
        "spark.cassandra.connection.host": c["hosts"][0],
        "spark.cassandra.auth.username": c["user"],
        "spark.cassandra.auth.password": c["password"],
    }
