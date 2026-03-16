# Langkah Deploy di VPS

## 1. Build dan push image web

```sh
cd "/home/andhika/Python/Data Engineering/indonesian-greeting-bot"

docker build -f backend/Dockerfile -t docker.io/mdhkrmd008/indonesian-greeting-bot-backend:latest .
docker push docker.io/mdhkrmd008/indonesian-greeting-bot-backend:latest

docker build -f frontend.Dockerfile -t docker.io/mdhkrmd008/indonesian-greeting-bot-frontend:latest .
docker push docker.io/mdhkrmd008/indonesian-greeting-bot-frontend:latest
```

Lanjut ke tahap berikutnya setelah kedua image berhasil di-push.

## 2. Apply CDC engine lineage di Kubernetes

```sh
kubectl apply -f "00-namespace.yaml"
kubectl apply -f "01-openlineage-configmap.yaml"
kubectl apply -f "02-kafka.yaml"
kubectl apply -f "03-kconnect.yaml"
kubectl apply -f "04-marquez-db.yaml"
kubectl apply -f "05-marquez-api.yaml"
kubectl apply -f "06-marquez-web.yaml"
kubectl apply -f "07-schema-registry.yaml"
kubectl apply -f "08-kafka-ui.yaml"
kubectl apply -f "09-ingress-public.yaml"
```

## 3. Verifikasi stack CDC

```sh
kubectl get pods -n cdc-engine-lineage
kubectl get svc -n cdc-engine-lineage
kubectl get ingress -n cdc-engine-lineage
```

## 4. Uji internal Kafka Connect dari cluster

```sh
kubectl run curltest --rm -it --image=curlimages/curl --restart=Never -n cdc-engine-lineage -- \
  curl -s http://kconnect:8083/connectors
```

## 5. Deploy web app di Kubernetes

```sh
kubectl apply -f "00-namespace.yaml"
kubectl apply -f "01-backend.yaml"
kubectl apply -f "02-frontend.yaml"
kubectl apply -f "03-ingress.yaml"
```

## 6. Verifikasi web

```sh
kubectl get pods -n indonesian-greeting-bot
kubectl get svc -n indonesian-greeting-bot
kubectl get ingress -n indonesian-greeting-bot
```

## 7. Uji dari browser

> Catatan: IP publik bisa berubah sewaktu-waktu.

- Web: http://indogreet-web.76.13.198.32.nip.io
- Marquez: http://marquez-web.76.13.198.32.nip.io
- Kafka UI: http://kafka-ui.76.13.198.32.nip.io

## MCP Server (FastMCP)

### 1. Install dependency backend

```sh
cd "/home/andhika/Python/Data Engineering/indonesian-greeting-bot"
pip install -r backend/requirements.txt
```

### 2. Siapkan env

Gunakan `.env` di root project. Variabel minimum:

```env
KAFKA_CONNECT_URL=http://your-kafka-connect-host:8083
FASTMCP_TRANSPORT=stdio
FASTMCP_HOST=0.0.0.0
FASTMCP_PORT=8001
CDC_ASSISTANT_MCP_MODE=in_memory
CDC_ASSISTANT_MCP_URL=http://localhost:8001/mcp
```

Catatan:
- `CDC_ASSISTANT_MCP_MODE=in_memory` membuat chat internal menjadi MCP client ke server FastMCP dalam proses yang sama.
- Jika ingin chat internal memakai server MCP HTTP terpisah, ubah ke `CDC_ASSISTANT_MCP_MODE=http` dan isi `CDC_ASSISTANT_MCP_URL`.

### 3. Jalankan MCP via stdio

```sh
cd "/home/andhika/Python/Data Engineering/indonesian-greeting-bot"
python backend/mcp_server.py
```

### 4. Jalankan MCP via HTTP

```sh
cd "/home/andhika/Python/Data Engineering/indonesian-greeting-bot"
FASTMCP_TRANSPORT=http FASTMCP_PORT=8001 python backend/mcp_server.py
```

### 5. Tools MCP yang tersedia

- `list_connectors`
- `get_connector_status`
- `get_connector_config`
- `get_connector_trace_log`
- `diagnose_connector_issue`
- `list_sink_targets`
- `lookup_cdc_docs`
- `validate_connector_config`
- `generate_source_connector_config`
- `generate_sink_connector_config`
- `create_connector`
- `delete_connector`
- `create_source_connector`
- `create_sink_connector`
