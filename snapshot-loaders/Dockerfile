FROM python:3.11-slim-bullseye

RUN apt-get update \
    && apt-get install -y --no-install-recommends tzdata \
    && rm -rf /var/lib/apt/lists/*

COPY libaio1_0.3.112-9_amd64.deb /tmp/
RUN dpkg -i /tmp/libaio1_0.3.112-9_amd64.deb && rm /tmp/libaio1_0.3.112-9_amd64.deb

COPY instantclient-basic-linux.x64-21.21.0.0.0dbru.zip /tmp/ic-basic.zip
RUN python -c "import zipfile; zipfile.ZipFile('/tmp/ic-basic.zip').extractall('/opt/oracle')" \
    && rm /tmp/ic-basic.zip

ENV ORACLE_HOME=/opt/oracle/instantclient_21_21
ENV LD_LIBRARY_PATH=${ORACLE_HOME}
ENV PATH=${ORACLE_HOME}:${PATH}
ENV TZ=Asia/Dhaka

# Create non-root user
RUN groupadd -r app && useradd -r -g app -m -d /home/app app

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY --chown=app:app . .

# Ensure /data is writable by app (checkpoint DB goes here)
RUN mkdir -p /data && chown app:app /data

USER app

VOLUME ["/data"]

ENTRYPOINT ["python", "loader.py", "--config", "config.yaml"]
