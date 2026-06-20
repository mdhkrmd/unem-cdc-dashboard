# Guide Demo Phase 3 dan Phase 4 — Kafka-to-Kafka MirrorMaker via UI

Dokumen ini menjelaskan cara demo **Phase 3 (SSL)** dan **Phase 4 (SASL_SSL)** dari PRD `PRD Kafka to Kafka MirrorMaker.txt` memakai UI CDC Dashboard.

Tujuan demo:

- UI bisa membuat `MirrorSourceConnector` ke Kafka Connect target.
- Kafka source dan Kafka target bisa dimirror lewat koneksi terenkripsi SSL.
- Kafka source dan Kafka target bisa dimirror lewat koneksi SASL_SSL (auth + encryption).
- Mode `Source/Normal` dan `Flattened` bisa dibuktikan dari UI.

---

## 1. Arsitektur Demo

```text
CDC Dashboard UI
  -> Backend dashboard
  -> Kafka Connect target REST API : localhost:8084
  -> kconnect-target container
  -> MirrorSourceConnector
      source.cluster.bootstrap.servers = kafka:<port>
      target.cluster.bootstrap.servers = kafka-target:<port>
  -> Kafka target topic
```

Port broker internal yang dipakai connector:

| Phase | Source Kafka | Target Kafka | Protocol |
|---|---:|---:|---|
| Phase 3 | `kafka:9095` | `kafka-target:9095` | `SSL` |
| Phase 4 | `kafka:9096` | `kafka-target:9096` | `SASL_SSL` |

> Penting: `source.cluster.bootstrap.servers` dan `target.cluster.bootstrap.servers` adalah alamat dari dalam network Podman/Compose, bukan dari browser. Jangan isi `localhost:19092` atau `localhost:29092` untuk connector.

---

## 2. Prasyarat

Source stack sudah jalan:

```bash
cd "/home/andhika/Python/Data Engineering/cdc-engine-lineage"
podman compose ps
```

Target stack sudah jalan:

```bash
cd "/home/andhika/Python/Data Engineering/kafka_sink"
podman compose ps
```

Kafka Connect target reachable:

```bash
curl -s http://localhost:8084/connectors | jq
```

Flat JSON plugin tersedia di Kafka Connect target:

```bash
curl -s 'http://localhost:8084/connector-plugins?connectorsOnly=false' \
  | jq -r '.[].class' \
  | grep 'JsonDebeziumFlatten'
```

Expected:

```text
com.cdc.connect.transforms.JsonDebeziumFlatten$Value
```

Truststore bisa dibaca oleh `kconnect-target`:

```bash
podman exec kconnect-target sh -lc '
id
ls -l /kafka/secrets/source.truststore.jks /kafka/secrets/target.truststore.jks
keytool -list -keystore /kafka/secrets/source.truststore.jks -storepass changeit >/dev/null && echo SOURCE_OK
keytool -list -keystore /kafka/secrets/target.truststore.jks -storepass changeit >/dev/null && echo TARGET_OK
'
```

Expected:

```text
SOURCE_OK
TARGET_OK
```

Jika dashboard backend jalan langsung di host, field Kafka Connect di UI:

| Field | Value |
|---|---|
| Kafka Connect IP | `localhost` |
| Kafka Connect Port | `8084` |

Jika dashboard backend jalan di container Podman, gunakan:

| Field | Value |
|---|---|
| Kafka Connect IP | `host.containers.internal` |
| Kafka Connect Port | `8084` |

---

## 3. Buat Topic Demo

### 3.1 Topic Phase 3 SSL

```bash
cd "/home/andhika/Python/Data Engineering/cdc-engine-lineage"

podman compose exec kafka bash -lc '
sed "s#/kafka/secrets#/etc/kafka/secrets#g" /etc/kafka/secrets/source-ssl-client.properties > /tmp/source-ssl.properties

/opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9095 \
  --command-config /tmp/source-ssl.properties \
  --create --if-not-exists \
  --topic demo.phase3.ssl \
  --partitions 1 \
  --replication-factor 1
'
```

### 3.2 Topic Phase 4 SASL_SSL + Flattened

```bash
cd "/home/andhika/Python/Data Engineering/cdc-engine-lineage"

podman compose exec kafka bash -lc '
sed "s#/kafka/secrets#/etc/kafka/secrets#g" /etc/kafka/secrets/source-sasl-ssl-client.properties > /tmp/source-sasl-ssl.properties

/opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9096 \
  --command-config /tmp/source-sasl-ssl.properties \
  --create --if-not-exists \
  --topic demo.phase4.saslssl.flat \
  --partitions 1 \
  --replication-factor 1
'
```

---

## 4. Demo Phase 3 — SSL dari UI

### 4.1 Narasi Demo

> Phase 3 membuktikan UI bisa membuat MirrorSourceConnector dengan koneksi Kafka terenkripsi SSL. Tidak ada username/password Kafka. Connector memakai truststore untuk validasi broker certificate.

### 4.2 Buka Form UI

1. Buka CDC Dashboard.
2. Buka menu connector / sink Kafka.
3. Klik **Add Sink Kafka Configuration**.
4. Isi Kafka Connect target ke `localhost:8084` atau `host.containers.internal:8084` sesuai cara dashboard dijalankan.

### 4.3 Main Field

| UI Field | Value |
|---|---|
| Nama Sink Target | `phase3-ssl-target` |
| Output Format | `Source/Normal` |
| Nama Connector | `mirror-phase3-ssl` |
| Jenis Connector | `org.apache.kafka.connect.mirror.MirrorSourceConnector` |
| Jumlah Tasks Maksimal | `1` |
| Source Cluster Alias | `source` |
| Target Cluster Alias | `sink` |
| Source Cluster Bootstrap Servers | `kafka:9095` |
| Target Cluster Bootstrap Servers | `kafka-target:9095` |
| Topik Kafka | `demo.phase3.ssl` |
| Key Converter | `org.apache.kafka.connect.converters.ByteArrayConverter` |
| Value Converter | `org.apache.kafka.connect.converters.ByteArrayConverter` |
| Emit Heartbeats Enabled | `true` |
| Refresh Topics Enabled | `true` |
| Refresh Topics Interval Seconds | `30` |
| Sync Topic Configs Enabled | `true` |
| Sync Topic ACLs Enabled | `false` |
| Replication Policy Class | `org.apache.kafka.connect.mirror.IdentityReplicationPolicy` |

### 4.4 Source Kafka Security

| UI Field | Value |
|---|---|
| Security Protocol | `SSL` |
| SSL Truststore Location | `/kafka/secrets/source.truststore.jks` |
| SSL Truststore Password | `changeit` |
| SSL Truststore Type | `JKS` |
| SSL Keystore Location | kosong |
| SSL Keystore Password | kosong |
| SSL Key Password | kosong |
| SSL Keystore Type | kosong / biarkan default |
| SSL Endpoint Identification Algorithm | `https` |

### 4.5 Target Kafka Security

| UI Field | Value |
|---|---|
| Security Protocol | `SSL` |
| SSL Truststore Location | `/kafka/secrets/target.truststore.jks` |
| SSL Truststore Password | `changeit` |
| SSL Truststore Type | `JKS` |
| SSL Keystore Location | kosong |
| SSL Keystore Password | kosong |
| SSL Key Password | kosong |
| SSL Keystore Type | kosong / biarkan default |
| SSL Endpoint Identification Algorithm | `https` |

> Keystore dikosongkan karena broker dev memakai `SSL_CLIENT_AUTH=none`. Client hanya perlu truststore.

### 4.6 Submit dan Validasi Connector

Klik submit/add.

Cek status:

```bash
curl -s http://localhost:8084/connectors/mirror-phase3-ssl/status | jq
```

Expected:

```json
{
  "name": "mirror-phase3-ssl",
  "connector": {
    "state": "RUNNING"
  }
}
```

### 4.7 Produce Message ke Source Kafka via SSL

```bash
cd "/home/andhika/Python/Data Engineering/cdc-engine-lineage"

podman compose exec kafka bash -lc '
sed "s#/kafka/secrets#/etc/kafka/secrets#g" /etc/kafka/secrets/source-ssl-client.properties > /tmp/source-ssl.properties

printf "{\"id\":301,\"phase\":\"3\",\"protocol\":\"SSL\",\"customer\":{\"name\":\"Budi\"},\"amount\":100000}\n" \
| /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server kafka:9095 \
  --producer.config /tmp/source-ssl.properties \
  --topic demo.phase3.ssl
'
```

### 4.8 Consume dari Target Kafka via SSL

```bash
cd "/home/andhika/Python/Data Engineering/kafka_sink"

podman compose exec kafka-target bash -lc '
sed "s#/kafka/secrets#/etc/kafka/secrets#g" /etc/kafka/secrets/target-ssl-client.properties > /tmp/target-ssl.properties

/opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka-target:9095 \
  --consumer.config /tmp/target-ssl.properties \
  --topic demo.phase3.ssl \
  --from-beginning \
  --max-messages 1 \
  --timeout-ms 20000
'
```

Expected output:

```json
{"id":301,"phase":"3","protocol":"SSL","customer":{"name":"Budi"},"amount":100000}
```

Bukti demo Phase 3:

- Connector `mirror-phase3-ssl` status `RUNNING`.
- Message source masuk target.
- Transport Kafka-to-Kafka memakai `SSL`.

---

## 5. Demo Phase 4 — SASL_SSL dari UI

### 5.1 Narasi Demo

> Phase 4 membuktikan UI bisa membuat MirrorSourceConnector production-like: koneksi terenkripsi SSL dan autentikasi SASL PLAIN. Demo juga menunjukkan mode Flattened dari UI.

### 5.2 Optional: Demo Password Salah

Tujuan: tunjukkan auth failure saat password salah.

Buat connector sementara dari UI:

| UI Field | Value |
|---|---|
| Nama Sink Target | `phase4-saslssl-wrong-target` |
| Output Format | `Source/Normal` |
| Nama Connector | `mirror-phase4-saslssl-wrong` |
| Source Cluster Bootstrap Servers | `kafka:9096` |
| Target Cluster Bootstrap Servers | `kafka-target:9096` |
| Topik Kafka | `demo.phase4.saslssl.flat` |

Source Kafka Security:

| UI Field | Value |
|---|---|
| Security Protocol | `SASL_SSL` |
| SASL Mechanism | `PLAIN` |
| SASL Username | `source-user` |
| SASL Password | `wrong-pass` |
| SSL Truststore Location | `/kafka/secrets/source.truststore.jks` |
| SSL Truststore Password | `changeit` |
| SSL Truststore Type | `JKS` |
| SSL Endpoint Identification Algorithm | `https` |

Target Kafka Security:

| UI Field | Value |
|---|---|
| Security Protocol | `SASL_SSL` |
| SASL Mechanism | `PLAIN` |
| SASL Username | `target-user` |
| SASL Password | `target-pass` |
| SSL Truststore Location | `/kafka/secrets/target.truststore.jks` |
| SSL Truststore Password | `changeit` |
| SSL Truststore Type | `JKS` |
| SSL Endpoint Identification Algorithm | `https` |

Cek status:

```bash
curl -s http://localhost:8084/connectors/mirror-phase4-saslssl-wrong/status | jq
```

Expected: connector/task `FAILED` dengan error autentikasi SASL.

Hapus connector salah:

```bash
curl -s -X DELETE http://localhost:8084/connectors/mirror-phase4-saslssl-wrong
```

### 5.3 Buat Connector Benar — SASL_SSL + Flattened

Buka **Add Sink Kafka Configuration** lagi.

### 5.4 Main Field

| UI Field | Value |
|---|---|
| Nama Sink Target | `phase4-saslssl-flat-target` |
| Output Format | `Flattened` |
| Nama Connector | `mirror-phase4-saslssl-flat` |
| Jenis Connector | `org.apache.kafka.connect.mirror.MirrorSourceConnector` |
| Jumlah Tasks Maksimal | `1` |
| Source Cluster Alias | `source` |
| Target Cluster Alias | `sink` |
| Source Cluster Bootstrap Servers | `kafka:9096` |
| Target Cluster Bootstrap Servers | `kafka-target:9096` |
| Topik Kafka | `demo.phase4.saslssl.flat` |
| Key Converter | `org.apache.kafka.connect.converters.ByteArrayConverter` |
| Value Converter | biarkan diubah otomatis oleh UI untuk Flattened |
| Emit Heartbeats Enabled | `true` |
| Refresh Topics Enabled | `true` |
| Refresh Topics Interval Seconds | `30` |
| Sync Topic Configs Enabled | `true` |
| Sync Topic ACLs Enabled | `false` |
| Replication Policy Class | `org.apache.kafka.connect.mirror.IdentityReplicationPolicy` |

Field Flat JSON yang muncul setelah pilih `Flattened`:

| UI Field | Value |
|---|---|
| Flat JSON Delimiter | `_` |
| Flat JSON Add Fields | `op` |
| Flat JSON Delete Handling Mode | `rewrite` |
| Flat JSON Drop Tombstones | `true` |
| Flat JSON Unwrap Debezium | `true` |
| Flat JSON Transform Type | `com.cdc.connect.transforms.JsonDebeziumFlatten$Value` |

### 5.5 Source Kafka Security

| UI Field | Value |
|---|---|
| Security Protocol | `SASL_SSL` |
| SASL Mechanism | `PLAIN` |
| SASL Username | `source-user` |
| SASL Password | `source-pass` |
| SASL JAAS Config | kosong, biarkan UI auto-generate |
| SSL Truststore Location | `/kafka/secrets/source.truststore.jks` |
| SSL Truststore Password | `changeit` |
| SSL Truststore Type | `JKS` |
| SSL Keystore Location | kosong |
| SSL Keystore Password | kosong |
| SSL Key Password | kosong |
| SSL Keystore Type | kosong / biarkan default |
| SSL Endpoint Identification Algorithm | `https` |

### 5.6 Target Kafka Security

| UI Field | Value |
|---|---|
| Security Protocol | `SASL_SSL` |
| SASL Mechanism | `PLAIN` |
| SASL Username | `target-user` |
| SASL Password | `target-pass` |
| SASL JAAS Config | kosong, biarkan UI auto-generate |
| SSL Truststore Location | `/kafka/secrets/target.truststore.jks` |
| SSL Truststore Password | `changeit` |
| SSL Truststore Type | `JKS` |
| SSL Keystore Location | kosong |
| SSL Keystore Password | kosong |
| SSL Key Password | kosong |
| SSL Keystore Type | kosong / biarkan default |
| SSL Endpoint Identification Algorithm | `https` |

> Jangan tertukar: `SASL Password` adalah `source-pass` / `target-pass`, sedangkan `SSL Truststore Password` selalu `changeit`.

### 5.7 Submit dan Validasi Connector

Klik submit/add.

Cek status:

```bash
curl -s http://localhost:8084/connectors/mirror-phase4-saslssl-flat/status | jq
```

Expected:

```json
{
  "name": "mirror-phase4-saslssl-flat",
  "connector": {
    "state": "RUNNING"
  }
}
```

Cek config penting tanpa menampilkan password:

```bash
curl -s http://localhost:8084/connectors/mirror-phase4-saslssl-flat/config | jq -r '
"source protocol: \(.["source.cluster.security.protocol"])",
"target protocol: \(.["target.cluster.security.protocol"])",
"source truststore password OK: \(.["source.cluster.ssl.truststore.password"] == "changeit")",
"target truststore password OK: \(.["target.cluster.ssl.truststore.password"] == "changeit")",
"transforms: \(.transforms)",
"flat type: \(.["transforms.jsonFlatten.type"])"
'
```

Expected:

```text
source protocol: SASL_SSL
target protocol: SASL_SSL
source truststore password OK: true
target truststore password OK: true
transforms: jsonFlatten
flat type: com.cdc.connect.transforms.JsonDebeziumFlatten$Value
```

### 5.8 Produce Nested JSON ke Source Kafka via SASL_SSL

```bash
cd "/home/andhika/Python/Data Engineering/cdc-engine-lineage"

podman compose exec kafka bash -lc '
sed "s#/kafka/secrets#/etc/kafka/secrets#g" /etc/kafka/secrets/source-sasl-ssl-client.properties > /tmp/source-sasl-ssl.properties

printf "{\"id\":401,\"phase\":\"4\",\"protocol\":\"SASL_SSL\",\"customer\":{\"name\":\"Sari\",\"city\":\"Bandung\"},\"amount\":125000}\n" \
| /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server kafka:9096 \
  --producer.config /tmp/source-sasl-ssl.properties \
  --topic demo.phase4.saslssl.flat
'
```

### 5.9 Consume dari Target Kafka via SASL_SSL

```bash
cd "/home/andhika/Python/Data Engineering/kafka_sink"

podman compose exec kafka-target bash -lc '
sed "s#/kafka/secrets#/etc/kafka/secrets#g" /etc/kafka/secrets/target-sasl-ssl-client.properties > /tmp/target-sasl-ssl.properties

/opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka-target:9096 \
  --consumer.config /tmp/target-sasl-ssl.properties \
  --topic demo.phase4.saslssl.flat \
  --from-beginning \
  --max-messages 1 \
  --timeout-ms 20000
'
```

Expected output sudah flat:

```json
{"id":401,"phase":"4","protocol":"SASL_SSL","customer_name":"Sari","customer_city":"Bandung","amount":125000}
```

Bukti demo Phase 4:

- Connector `mirror-phase4-saslssl-flat` status `RUNNING`.
- Wrong password bisa menghasilkan auth failure.
- Correct password membuat connector running.
- Message source masuk target lewat `SASL_SSL`.
- Output target sudah flat karena UI memakai `Flattened`.

---

## 6. Varian Demo dengan Topic Database CDC

Jika ingin demo sampai baca log database, ganti field **Topik Kafka** di UI dari topic demo ke topic Debezium asli.

Contoh SQL Server:

```text
samplev2.TestDatabase.dbo.orders_v2
```

Alur demo:

```text
SQL Server INSERT/UPDATE/DELETE
  -> Debezium source connector di source Connect :8083
  -> source Kafka topic samplev2.TestDatabase.dbo.orders_v2
  -> MirrorSourceConnector SSL/SASL_SSL di target Connect :8084
  -> target Kafka topic samplev2.TestDatabase.dbo.orders_v2
```

Cek source connector DB:

```bash
curl -s http://localhost:8083/connectors | jq
curl -s http://localhost:8083/connectors/<NAMA_SOURCE_CONNECTOR>/status | jq
```

Cek source topic muncul:

```bash
cd "/home/andhika/Python/Data Engineering/cdc-engine-lineage"

podman compose exec kafka bash -lc '
/opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9093 \
  --list | grep "samplev2.TestDatabase.dbo.orders_v2"
'
```

Jika pakai Phase 3, update connector SSL agar mirror topic DB:

```bash
curl -s http://localhost:8084/connectors/mirror-phase3-ssl/config \
| jq '.topics="samplev2.TestDatabase.dbo.orders_v2"' \
> /tmp/mirror-phase3-ssl.json

curl -s -X PUT \
  http://localhost:8084/connectors/mirror-phase3-ssl/config \
  -H 'Content-Type: application/json' \
  --data-binary @/tmp/mirror-phase3-ssl.json \
| jq
```

Jika pakai Phase 4, update connector SASL_SSL flat agar mirror topic DB:

```bash
curl -s http://localhost:8084/connectors/mirror-phase4-saslssl-flat/config \
| jq '.topics="samplev2.TestDatabase.dbo.orders_v2"' \
> /tmp/mirror-phase4-saslssl-flat.json

curl -s -X PUT \
  http://localhost:8084/connectors/mirror-phase4-saslssl-flat/config \
  -H 'Content-Type: application/json' \
  --data-binary @/tmp/mirror-phase4-saslssl-flat.json \
| jq
```

Trigger DB event:

```sql
INSERT INTO dbo.orders_v2 (...)
VALUES (...);

UPDATE dbo.orders_v2
SET ... = ...
WHERE ... = ...;

DELETE FROM dbo.orders_v2
WHERE ... = ...;
```

Consume target Phase 3:

```bash
cd "/home/andhika/Python/Data Engineering/kafka_sink"

podman compose exec kafka-target bash -lc '
sed "s#/kafka/secrets#/etc/kafka/secrets#g" /etc/kafka/secrets/target-ssl-client.properties > /tmp/target-ssl.properties

/opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka-target:9095 \
  --consumer.config /tmp/target-ssl.properties \
  --topic samplev2.TestDatabase.dbo.orders_v2 \
  --from-beginning \
  --timeout-ms 20000 \
  --property print.key=true \
  --property key.separator=" | "
'
```

Consume target Phase 4:

```bash
cd "/home/andhika/Python/Data Engineering/kafka_sink"

podman compose exec kafka-target bash -lc '
sed "s#/kafka/secrets#/etc/kafka/secrets#g" /etc/kafka/secrets/target-sasl-ssl-client.properties > /tmp/target-sasl-ssl.properties

/opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka-target:9096 \
  --consumer.config /tmp/target-sasl-ssl.properties \
  --topic samplev2.TestDatabase.dbo.orders_v2 \
  --from-beginning \
  --timeout-ms 20000 \
  --property print.key=true \
  --property key.separator=" | "
'
```

---

## 7. Cleanup Demo

Hapus connector demo:

```bash
curl -s -X DELETE http://localhost:8084/connectors/mirror-phase3-ssl
curl -s -X DELETE http://localhost:8084/connectors/mirror-phase4-saslssl-flat
curl -s -X DELETE http://localhost:8084/connectors/mirror-phase4-saslssl-wrong
```

Hapus topic demo jika perlu:

```bash
cd "/home/andhika/Python/Data Engineering/cdc-engine-lineage"

podman compose exec kafka bash -lc '
sed "s#/kafka/secrets#/etc/kafka/secrets#g" /etc/kafka/secrets/source-ssl-client.properties > /tmp/source-ssl.properties
sed "s#/kafka/secrets#/etc/kafka/secrets#g" /etc/kafka/secrets/source-sasl-ssl-client.properties > /tmp/source-sasl-ssl.properties

/opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9095 \
  --command-config /tmp/source-ssl.properties \
  --delete --if-exists \
  --topic demo.phase3.ssl

/opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9096 \
  --command-config /tmp/source-sasl-ssl.properties \
  --delete --if-exists \
  --topic demo.phase4.saslssl.flat
'
```

---

## 8. Troubleshooting Cepat

### 8.1 `AccessDeniedException: /kafka/secrets/*.truststore.jks`

Penyebab: container Kafka Connect tidak bisa baca file secret.

Cek:

```bash
podman exec kconnect-target sh -lc '
id
ls -l /kafka/secrets/source.truststore.jks /kafka/secrets/target.truststore.jks
test -r /kafka/secrets/source.truststore.jks && echo SOURCE_OK || echo SOURCE_FAIL
test -r /kafka/secrets/target.truststore.jks && echo TARGET_OK || echo TARGET_FAIL
'
```

Fix dev cepat:

```bash
cd "/home/andhika/Python/Data Engineering/kafka_sink"
chmod 644 secrets/source.truststore.jks secrets/target.truststore.jks
```

Truststore boleh `644` untuk dev. Jangan ubah `ca.key` jadi public.

### 8.2 `Keystore was tampered with, or password was incorrect`

Penyebab umum: field `SSL Truststore Password` salah.

Nilai benar:

```text
SSL Truststore Password = changeit
```

Jangan isi `SSL Truststore Password` dengan:

```text
source-pass
target-pass
```

`source-pass` dan `target-pass` hanya untuk `SASL Password`.

### 8.3 Connector tidak bisa resolve broker

Penyebab: bootstrap server salah.

Connector harus pakai:

```text
kafka:9095
kafka-target:9095
kafka:9096
kafka-target:9096
```

Bukan:

```text
localhost:19092
localhost:29092
```

### 8.4 Flat JSON plugin missing

Cek:

```bash
curl -s 'http://localhost:8084/connector-plugins?connectorsOnly=false' \
  | jq -r '.[].class' \
  | grep 'JsonDebeziumFlatten'
```

Jika kosong, rebuild target Connect image dari `cdc-engine-lineage` lalu recreate `kconnect-target`.

### 8.5 Endpoint identification error / SSL hostname error

Cert dev dibuat untuk host internal:

```text
kafka
kafka-target
localhost
127.0.0.1
```

Untuk connector, gunakan host internal `kafka` dan `kafka-target`, lalu `SSL Endpoint Identification Algorithm = https` tetap valid.

Jika mengganti bootstrap host ke IP lain, cert SAN bisa tidak cocok. Untuk dev emergency bisa kosongkan `SSL Endpoint Identification Algorithm`, tapi untuk demo utama tetap pakai `https`.

---

## 9. Checklist Bukti Demo

Phase 3 SSL:

- [ ] UI Add Sink Kafka sukses.
- [ ] `mirror-phase3-ssl` status `RUNNING`.
- [ ] Source bootstrap `kafka:9095`.
- [ ] Target bootstrap `kafka-target:9095`.
- [ ] Security protocol `SSL`.
- [ ] Target consumer baca message dari topic `demo.phase3.ssl`.

Phase 4 SASL_SSL:

- [ ] Wrong password demo menghasilkan auth failure.
- [ ] Correct connector `mirror-phase4-saslssl-flat` status `RUNNING`.
- [ ] Source bootstrap `kafka:9096`.
- [ ] Target bootstrap `kafka-target:9096`.
- [ ] Security protocol `SASL_SSL`.
- [ ] SASL mechanism `PLAIN`.
- [ ] Target consumer baca message dari topic `demo.phase4.saslssl.flat`.
- [ ] Output target flat: `customer_name`, `customer_city`, bukan nested `customer`.
