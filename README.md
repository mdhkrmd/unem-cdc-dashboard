# Langkah Deploy di VPS

## 1. Build dan push image web

```sh
cd "/home/andhika/Python/Data Engineering/unem-cdc-dashboard"

docker build -f backend/Dockerfile -t docker.io/mdhkrmd008/unem-cdc-dashboard-backend:latest .
docker push docker.io/mdhkrmd008/unem-cdc-dashboard-backend:latest

docker build -f frontend.Dockerfile -t docker.io/mdhkrmd008/unem-cdc-dashboard-frontend:latest .
docker push docker.io/mdhkrmd008/unem-cdc-dashboard-frontend:latest
```

Lanjut ke tahap berikutnya setelah kedua image berhasil di-push.

## 2. Apply CDC engine lineage di Kubernetes

```sh
kubectl apply -f "00-namespace.yaml"
kubectl apply -f "02-kafka.yaml"
kubectl apply -f "03-kconnect.yaml"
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
kubectl get pods -n unem-cdc-dashboard
kubectl get svc -n unem-cdc-dashboard
kubectl get ingress -n unem-cdc-dashboard
```

## 7. Uji dari browser

> Catatan: IP publik bisa berubah sewaktu-waktu.

- Web: http://indogreet-web.76.13.198.32.nip.io
- Kafka UI: http://kafka-ui.76.13.198.32.nip.io
