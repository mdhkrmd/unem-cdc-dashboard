#!/usr/bin/env bash
set -euo pipefail

PASSWORD="${KAFKA_DEV_CERT_PASSWORD:-changeit}"
VALIDITY_DAYS="${KAFKA_DEV_CERT_VALIDITY_DAYS:-3650}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DASHBOARD_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
DATA_ENGINEERING_DIR="$(cd "${DASHBOARD_DIR}/.." && pwd)"
SOURCE_SECRETS_DIR="${SOURCE_SECRETS_DIR:-${DATA_ENGINEERING_DIR}/cdc-engine-lineage/secrets}"
TARGET_SECRETS_DIR="${TARGET_SECRETS_DIR:-${DATA_ENGINEERING_DIR}/kafka_sink/secrets}"
WORK_DIR="$(mktemp -d)"

trap 'rm -rf "${WORK_DIR}"' EXIT

require_cmd() {
  local name="$1"
  if ! command -v "${name}" >/dev/null 2>&1; then
    echo "Missing required command: ${name}" >&2
    exit 1
  fi
}

require_cmd openssl
require_cmd keytool
require_cmd install

mkdir -p "${SOURCE_SECRETS_DIR}" "${TARGET_SECRETS_DIR}"

openssl req \
  -new \
  -x509 \
  -nodes \
  -days "${VALIDITY_DAYS}" \
  -sha256 \
  -subj "/CN=cdc-dev-kafka-ca" \
  -keyout "${WORK_DIR}/ca.key" \
  -out "${WORK_DIR}/ca.crt" >/dev/null 2>&1

generate_broker_store() {
  local alias="$1"
  local common_name="$2"
  local keytool_san="$3"
  local openssl_san="$4"
  local keystore="${WORK_DIR}/${alias}.keystore.jks"
  local truststore="${WORK_DIR}/${alias}.truststore.jks"
  local csr="${WORK_DIR}/${alias}.csr"
  local cert="${WORK_DIR}/${alias}.signed.crt"
  local extfile="${WORK_DIR}/${alias}.openssl.ext"

  cat > "${extfile}" <<EOF
subjectAltName=${openssl_san}
extendedKeyUsage=serverAuth,clientAuth
EOF

  keytool -genkeypair \
    -alias "${alias}" \
    -keyalg RSA \
    -keysize 2048 \
    -validity "${VALIDITY_DAYS}" \
    -keystore "${keystore}" \
    -storetype JKS \
    -storepass "${PASSWORD}" \
    -keypass "${PASSWORD}" \
    -dname "CN=${common_name}" \
    -ext "SAN=${keytool_san}" >/dev/null 2>&1

  keytool -certreq \
    -alias "${alias}" \
    -keystore "${keystore}" \
    -storepass "${PASSWORD}" \
    -file "${csr}" \
    -ext "SAN=${keytool_san}" >/dev/null 2>&1

  openssl x509 \
    -req \
    -in "${csr}" \
    -CA "${WORK_DIR}/ca.crt" \
    -CAkey "${WORK_DIR}/ca.key" \
    -CAcreateserial \
    -out "${cert}" \
    -days "${VALIDITY_DAYS}" \
    -sha256 \
    -extfile "${extfile}" >/dev/null 2>&1

  keytool -importcert \
    -alias CARoot \
    -keystore "${keystore}" \
    -storepass "${PASSWORD}" \
    -file "${WORK_DIR}/ca.crt" \
    -noprompt >/dev/null 2>&1

  keytool -importcert \
    -alias "${alias}" \
    -keystore "${keystore}" \
    -storepass "${PASSWORD}" \
    -file "${cert}" \
    -noprompt >/dev/null 2>&1

  keytool -importcert \
    -alias CARoot \
    -keystore "${truststore}" \
    -storetype JKS \
    -storepass "${PASSWORD}" \
    -file "${WORK_DIR}/ca.crt" \
    -noprompt >/dev/null 2>&1
}

generate_broker_store \
  source \
  kafka \
  "dns:kafka,dns:localhost,ip:127.0.0.1" \
  "DNS:kafka,DNS:localhost,IP:127.0.0.1"

generate_broker_store \
  target \
  kafka-target \
  "dns:kafka-target,dns:localhost,ip:127.0.0.1" \
  "DNS:kafka-target,DNS:localhost,IP:127.0.0.1"

write_client_properties() {
  local dir="$1"

  cat > "${dir}/source-ssl-client.properties" <<EOF
security.protocol=SSL
ssl.truststore.location=/kafka/secrets/source.truststore.jks
ssl.truststore.password=${PASSWORD}
ssl.truststore.type=JKS
ssl.endpoint.identification.algorithm=https
EOF

  cat > "${dir}/target-ssl-client.properties" <<EOF
security.protocol=SSL
ssl.truststore.location=/kafka/secrets/target.truststore.jks
ssl.truststore.password=${PASSWORD}
ssl.truststore.type=JKS
ssl.endpoint.identification.algorithm=https
EOF

  cat > "${dir}/source-sasl-plaintext-client.properties" <<EOF
security.protocol=SASL_PLAINTEXT
sasl.mechanism=PLAIN
sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="source-user" password="source-pass";
EOF

  cat > "${dir}/target-sasl-plaintext-client.properties" <<EOF
security.protocol=SASL_PLAINTEXT
sasl.mechanism=PLAIN
sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="target-user" password="target-pass";
EOF

  cat > "${dir}/source-sasl-ssl-client.properties" <<EOF
security.protocol=SASL_SSL
sasl.mechanism=PLAIN
sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="source-user" password="source-pass";
ssl.truststore.location=/kafka/secrets/source.truststore.jks
ssl.truststore.password=${PASSWORD}
ssl.truststore.type=JKS
ssl.endpoint.identification.algorithm=https
EOF

  cat > "${dir}/target-sasl-ssl-client.properties" <<EOF
security.protocol=SASL_SSL
sasl.mechanism=PLAIN
sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="target-user" password="target-pass";
ssl.truststore.location=/kafka/secrets/target.truststore.jks
ssl.truststore.password=${PASSWORD}
ssl.truststore.type=JKS
ssl.endpoint.identification.algorithm=https
EOF

  cat > "${dir}/source.properties" <<EOF
sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="source-user" password="source-pass";
truststore.location=/kafka/secrets/source.truststore.jks
truststore.password=${PASSWORD}
keystore.location=/kafka/secrets/source.keystore.jks
keystore.password=${PASSWORD}
key.password=${PASSWORD}
EOF

  cat > "${dir}/target.properties" <<EOF
sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="target-user" password="target-pass";
truststore.location=/kafka/secrets/target.truststore.jks
truststore.password=${PASSWORD}
keystore.location=/kafka/secrets/target.keystore.jks
keystore.password=${PASSWORD}
key.password=${PASSWORD}
EOF
}

install_generated_files() {
  local dir="$1"

  install -m 0644 "${WORK_DIR}/ca.crt" "${dir}/ca.crt"
  install -m 0600 "${WORK_DIR}/ca.key" "${dir}/ca.key"
  install -m 0600 "${WORK_DIR}/source.keystore.jks" "${dir}/source.keystore.jks"
  install -m 0600 "${WORK_DIR}/source.truststore.jks" "${dir}/source.truststore.jks"
  install -m 0600 "${WORK_DIR}/target.keystore.jks" "${dir}/target.keystore.jks"
  install -m 0600 "${WORK_DIR}/target.truststore.jks" "${dir}/target.truststore.jks"

  printf '%s' "${PASSWORD}" > "${dir}/source.keystore.credentials"
  printf '%s' "${PASSWORD}" > "${dir}/source.key.credentials"
  printf '%s' "${PASSWORD}" > "${dir}/source.truststore.credentials"
  printf '%s' "${PASSWORD}" > "${dir}/target.keystore.credentials"
  printf '%s' "${PASSWORD}" > "${dir}/target.key.credentials"
  printf '%s' "${PASSWORD}" > "${dir}/target.truststore.credentials"

  write_client_properties "${dir}"
  chmod 0600 "${dir}"/*.properties "${dir}"/*.credentials
}

install_generated_files "${SOURCE_SECRETS_DIR}"
install_generated_files "${TARGET_SECRETS_DIR}"

cat <<EOF
Generated dev Kafka SSL secrets:
- Source stack: ${SOURCE_SECRETS_DIR}
- Target stack: ${TARGET_SECRETS_DIR}

Phase 3 UI values:
- Source bootstrap: kafka:9095, protocol SSL, truststore /kafka/secrets/source.truststore.jks, password ${PASSWORD}, type JKS
- Target bootstrap: kafka-target:9095, protocol SSL, truststore /kafka/secrets/target.truststore.jks, password ${PASSWORD}, type JKS

Phase 4 UI values:
- Source bootstrap: kafka:9096, protocol SASL_SSL, mechanism PLAIN, source-user/source-pass, truststore /kafka/secrets/source.truststore.jks
- Target bootstrap: kafka-target:9096, protocol SASL_SSL, mechanism PLAIN, target-user/target-pass, truststore /kafka/secrets/target.truststore.jks

Phase 5 ConfigProvider references:
- Source JAAS: \${file:/kafka/secrets/source.properties:sasl.jaas.config}
- Source truststore password: \${file:/kafka/secrets/source.properties:truststore.password}
- Target JAAS: \${file:/kafka/secrets/target.properties:sasl.jaas.config}
- Target truststore password: \${file:/kafka/secrets/target.properties:truststore.password}
EOF
