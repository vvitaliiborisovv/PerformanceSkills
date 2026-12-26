#!/bin/sh
set -eu

tests=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
assets=$(CDPATH= cd -- "$tests/../.." && pwd)
work=$(mktemp -d)
if [ -n "${JAVA_HOME:-}" ]; then export PATH="$JAVA_HOME/bin:$PATH"; fi
receiver=
cleanup() {
  if [ -n "$receiver" ]; then
    kill "$receiver" 2>/dev/null || true
    wait "$receiver" 2>/dev/null || true
  fi
  if [ "${KEEP_SMOKE_FILES:-0}" = 1 ]; then
    printf 'Smoke output: %s\n' "$work"
  else
    rm -rf "$work"
  fi
}
trap cleanup EXIT
trap 'exit 130' INT TERM

mkdir -p "$work/src/test/resources" "$work/src/test/scala"
cp "$assets/maven/pom.xml" "$work/pom.xml"
cp "$assets/maven/gatling.conf" "$work/src/test/resources/"
cp "$assets/monitoring/LiveMetrics.scala" "$assets/monitoring/ProtocolMetrics.scala" "$tests/MetricsSmoke.scala" "$work/src/test/scala/"

keytool -genkeypair -alias local -keyalg EC -groupname secp256r1 -dname 'CN=smoke.invalid' -validity 2 \
  -ext SAN=IP:127.0.0.1 -keystore "$work/local.p12" -storepass localtest >"$work/key.log" 2>&1
keytool -exportcert -alias local -keystore "$work/local.p12" -storepass localtest -file "$work/local.cer" >>"$work/key.log" 2>&1
keytool -importcert -noprompt -alias local -keystore "$work/trust.p12" -storepass localtest -file "$work/local.cer" >>"$work/key.log" 2>&1

java "$tests/LocalReceiver.java" "$work" >"$work/receiver.log" 2>&1 &
receiver=$!
attempt=0
until [ -s "$work/port" ]; do
  attempt=$((attempt + 1))
  if [ "$attempt" -gt 20 ] || ! kill -0 "$receiver" 2>/dev/null; then
    cat "$work/receiver.log" >&2
    exit 1
  fi
  sleep 1
done

url="https://127.0.0.1:$(cat "$work/port")"
export SMOKE_BASE_URL="$url" INFLUX_URL="$url" RUN_ID=smoke GENERATOR_ID=local
export INFLUX_ORG='local org' INFLUX_TOKEN='test-token-local-only'
export JAVA_TOOL_OPTIONS="-Djavax.net.ssl.trustStore=$work/trust.p12 -Djavax.net.ssl.trustStorePassword=localtest"
mvn -o -B -f "$work/pom.xml" test-compile >"$work/compile.log" 2>&1 || {
  cat "$work/compile.log" >&2
  exit 1
}

run() {
  label=$1
  shift
  env "$@" mvn -o -B -f "$work/pom.xml" -Dgatling.simulationClass=MetricsSmoke gatling:test >"$work/$label.log" 2>&1 || {
    cat "$work/$label.log" >&2
    exit 1
  }
}

run success LIVE_METRICS=true INFLUX_BUCKET='local bucket'
run off LIVE_METRICS=false INFLUX_BUCKET='local bucket'
run reject LIVE_METRICS=true INFLUX_BUCKET=reject
run untrusted LIVE_METRICS=true INFLUX_BUCKET='local bucket' INFLUX_URL="https://localhost:$(cat "$work/port")"
run overflow LIVE_METRICS=true INFLUX_BUCKET=overflow INFLUX_QUEUE_CAPACITY=1 SMOKE_MODE=overflow

python3 "$tests/verify.py" "$work"
