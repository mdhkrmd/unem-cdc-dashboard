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
