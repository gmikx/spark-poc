FROM quay.io/jupyterhub/jupyterhub:5
# krb5-user: kadmin i kinit (konta studentów i superużytkownik HDFS przy nakładce compose.kerberos.yaml; curl robi SPNEGO do WebHDFS)
RUN apt-get update && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends krb5-user curl && rm -rf /var/lib/apt/lists/*
RUN pip install --no-cache-dir dockerspawner jupyterhub-idle-culler jupyterhub-ldapauthenticator cassandra-driver neo4j
COPY hub/jupyterhub_config.py /etc/jupyterhub/jupyterhub_config.py
COPY provision/spark_provision.py /etc/jupyterhub/spark_provision.py
CMD ["jupyterhub", "-f", "/etc/jupyterhub/jupyterhub_config.py"]
