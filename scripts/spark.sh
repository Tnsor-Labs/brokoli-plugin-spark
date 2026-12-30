#!/usr/bin/env bash
# Apache Kyuubi and Apache Livy with Spark in Docker, for the tests:
#   eval "$(scripts/spark.sh start)" && go test ./...
#   scripts/spark.sh stop
set -euo pipefail
name=brokoli-test-spark
kyuubi=apache/kyuubi:${KYUUBI:-1.13.0}-spark
livy=0.9.0-incubating
stop() { docker rm -f "$name-kyuubi" "$name-livy" >/dev/null 2>&1 || true; }
wait_for() { # name, address
  for _ in $(seq 90); do
    curl -sf "$2" >/dev/null 2>&1 && return
    sleep 1
  done
  echo "$1 did not start" >&2
  docker logs --tail 40 "$name-$1" >&2
  exit 1
}
case ${1:-} in
stop) stop ;;
start)
  stop
  # Livy has no image. It runs on the Spark of Kyuubi's, which gets Python for
  # the applications that need it.
  docker build -q -t "$name" --build-arg "BASE=$kyuubi" --build-arg "LIVY=$livy" - >&2 <<'DOCKERFILE'
ARG BASE
FROM ${BASE}
ARG LIVY
USER root
RUN apt-get update -qq && apt-get install -y -qq python3 >/dev/null
RUN set -e; f=apache-livy-${LIVY}_2.12-bin.zip; cd /tmp; \
    curl -sSfLO "https://archive.apache.org/dist/incubator/livy/${LIVY}/$f"; \
    curl -sSfL "https://archive.apache.org/dist/incubator/livy/${LIVY}/$f.sha512" | grep -oiE '[0-9a-f]{128}' | sed "s/$/  $f/" | sha512sum -c -; \
    mkdir /opt/livy; cd /opt/livy; "$JAVA_HOME/bin/jar" xf "/tmp/$f"; mv */* .; mkdir -p logs; chmod +x bin/*; rm "/tmp/$f"; \
    printf 'livy.spark.master = local\nlivy.file.local-dir-whitelist = /opt/\nlivy.server.csrf-protection.enabled = true\n' > conf/livy.conf; \
    chown -R kyuubi /opt/livy
USER kyuubi
WORKDIR /opt/livy
CMD ["sh", "-c", "SPARK_HOME=$(ls -d /opt/kyuubi/externals/spark-*) exec bin/livy-server"]
DOCKERFILE
  docker run -d --name "$name-kyuubi" -p 127.0.0.1::10099 "$name" sh -c "cd /opt/kyuubi && exec bin/kyuubi run" >/dev/null
  docker run -d --name "$name-livy" -p 127.0.0.1::8998 "$name" >/dev/null
  k=http://$(docker port "$name-kyuubi" 10099) l=http://$(docker port "$name-livy" 8998)
  wait_for kyuubi "$k/api/v1/ping"
  wait_for livy "$l/version"
  examples=$(docker exec "$name-kyuubi" sh -c 'ls -d /opt/kyuubi/externals/spark-*/examples')
  echo "export BROKOLI_TEST_KYUUBI=$k BROKOLI_TEST_LIVY=$l BROKOLI_TEST_SPARK_EXAMPLES=$examples"
  ;;
*) echo "usage: $0 start | stop" >&2; exit 2 ;;
esac
