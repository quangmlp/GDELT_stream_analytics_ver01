# Rendered by deployment.package; build only the isolated generated context.
# Requires BuildKit for the final network-disabled runtime check.
FROM @@BASE_IMAGE@@
SHELL ["/bin/bash", "-o", "pipefail", "-c"]
RUN --mount=type=bind,source=.,target=/build,readonly \
    cd /build && test ! -e INCOMPLETE && sha256sum --check checksums.sha256
RUN --mount=type=bind,source=.,target=/build,readonly \
    test "$(dpkg --print-architecture)" = amd64 && \
    . /etc/os-release && test "$VERSION_ID" = 26.04 && \
    dpkg-deb --extract /build/inputs/ca-certificates.deb /tmp/a1-ca && \
    cat /tmp/a1-ca/usr/share/ca-certificates/mozilla/*.crt > /tmp/a1-ca.pem && \
    printf '%s\n' 'Types: deb' \
      'URIs: https://snapshot.ubuntu.com/ubuntu/@@APT_SNAPSHOT@@/' \
      'Suites: resolute resolute-updates resolute-security' \
      'Components: main universe' \
      'Signed-By: /usr/share/keyrings/ubuntu-archive-keyring.gpg' \
      > /etc/apt/sources.list.d/ubuntu.sources && \
    apt-get -o Acquire::https::CaInfo=/tmp/a1-ca.pem -o APT::Update::Error-Mode=any update && \
    bash /build/fetch-apt.sh 'https://snapshot.ubuntu.com/ubuntu/@@APT_SNAPSHOT@@/' \
      build-essential pkg-config git ca-certificates xz-utils \
      libssl-dev zlib1g-dev libbz2-dev libreadline-dev libsqlite3-dev \
      libffi-dev liblzma-dev libexpat1-dev uuid-dev \
      /build/inputs/openjdk-17-*-headless_17.0.21.0.3+1-1~26.04.1_amd64.deb && \
    rm -rf /tmp/a1-ca /tmp/a1-ca.pem
RUN --mount=type=bind,source=.,target=/build,readonly \
    tar -xJf /build/inputs/Python-3.14.4.tar.xz -C /tmp && \
    cd /tmp/Python-3.14.4 && ./configure --prefix=/opt/python --with-ensurepip=install && \
    make -j2 && make install && ln -s python3.14 /opt/python/bin/python && \
    cd / && rm -rf /tmp/Python-3.14.4
ENV PATH="/opt/python/bin:/usr/lib/jvm/java-17-openjdk-amd64/bin:${PATH}" \
    JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 \
    PYSPARK_PYTHON=/opt/python/bin/python3.14 \
    PYSPARK_DRIVER_PYTHON=/opt/python/bin/python3.14 \
    PYTHONDONTWRITEBYTECODE=1 TZ=UTC \
    SPARK_HOME=/opt/python/lib/python3.14/site-packages/pyspark \
    SPARK_WORKER_DIR=/work/worker SPARK_LOCAL_DIRS=/work/spark \
    SPARK_LOG_DIR=/work/logs SPARK_PID_DIR=/work/run \
    PYTHONPATH=/opt/gdelt \
    M04_SCRATCH=/work/scratch \
    M04_COMMIT_JAR=/opt/gdelt/.local-data/m04-build/spark-4.1.3-scala-2.13-iceberg-1.12.0-jdbc-42.7.8/m04-commit.jar \
    SPARK_SUBMIT_OPTS=-Divy.default.ivy.user.dir=/opt/ivy \
    HOME=/home/gdelt
RUN --mount=type=bind,source=.,target=/build,readonly \
    python -m pip install --no-cache-dir --no-index --no-deps --require-hashes \
      --find-links=/build/inputs/wheels -r /build/inputs/python.lock && python -m pip check
RUN --mount=type=bind,source=.,target=/build,readonly \
    cp -a /build/source /opt/gdelt && cp -a /build/inputs/ivy /opt/ivy && \
    git config --system --add safe.directory /opt/gdelt && \
    mkdir -p /opt/a1 && cp /build/build-manifest.json /opt/a1/build-manifest.json && \
    dpkg-query -W -f='${Package}\t${Version}\n' > /opt/a1/os-packages.tsv
WORKDIR /opt/gdelt
RUN python -m storage.build \
      --iceberg-jar /opt/ivy/jars/org.apache.iceberg_iceberg-spark-runtime-4.1_2.13-1.12.0.jar \
      --sha256 "$(sha256sum /opt/ivy/jars/org.apache.iceberg_iceberg-spark-runtime-4.1_2.13-1.12.0.jar | cut -d' ' -f1)" && \
    groupadd --gid 10001 gdelt && useradd --uid 10001 --gid 10001 --create-home gdelt && \
    mkdir -p /work/scratch /work/worker /work/spark /work/logs /work/run /opt/gdelt/.local-data/phase3 && \
    ln -s /opt/ivy /opt/gdelt/.local-data/phase3/ivy && \
    ln -s /opt/ivy /home/gdelt/.ivy2 && \
    chown -R 10001:10001 /work /opt/ivy /home/gdelt /opt/gdelt/.local-data/phase3 && \
    python -m deployment.runtime record
USER 10001:10001
RUN --network=none python -m deployment.runtime probe --master 'local[2]' \
      --ivy /opt/ivy --output /work/build-probe.json
CMD ["python", "-m", "deployment.runtime", "verify"]
