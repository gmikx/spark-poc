"""Pomocnik HDFS dla notebooków i skryptów: klient WebHDFS z właściwym adresem i użytkownikiem.

    import sparkhdfs
    fs = sparkhdfs.client()
    fs.upload("dane.csv", "plik_lokalny.csv")        # do /user/<login>/dane.csv
    fs.download("wynik.parquet", "wynik_lokalny", n_threads=1)
    fs.list(".")
"""
import getpass
import os

from hdfs import InsecureClient

# Kerberos (compose.kerberos.yaml): wolumen krb-conf zawiera konfigurację klienta; tożsamość daje bilet (SPNEGO), nie nazwa z środowiska
KERBEROS = os.path.exists("/etc/krb5/hadoop-core.xml")


def client():
    user = getpass.getuser() if KERBEROS else (os.environ.get("HADOOP_USER_NAME") or getpass.getuser())
    if KERBEROS:
        from hdfs.ext.kerberos import KerberosClient

        return KerberosClient(os.environ.get("HDFS_HTTPFS", "http://httpfs:14000"), mutual_auth="OPTIONAL", root=f"/user/{user}")
    return InsecureClient(os.environ.get("HDFS_WEBHDFS", "http://namenode:9870"), user=user, root=f"/user/{user}")
