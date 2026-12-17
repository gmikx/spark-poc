# ui-proxy: pośrednik między nginx (po zalogowaniu administratora) a interfejsem WWW NameNode'a z Kerberosem (compose.kerberos-ui.yaml)
FROM ubuntu:22.04
RUN apt-get update \
 && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends python3 python3-requests python3-requests-kerberos krb5-user ca-certificates \
 && rm -rf /var/lib/apt/lists/*
COPY app.py /app/app.py
RUN chmod 0644 /app/app.py
USER 65534:65534
CMD ["python3", "-u", "/app/app.py"]
