# Lớp phục vụ: Redis và Grafana

Tùy chọn, bật sau khi cụm cơ sở và Trino đã chạy. Cả hai chạy trên node `storage`
với giới hạn nhỏ (Redis 128 MiB, Grafana 384 MiB). Kiểm tra RAM node trước khi bật.

```bash
kubectl kustomize deploy/k3s/serving | kubectl apply -f -
bash analytics/pipeline.sh analytics DIM_SYMBOL_PATH=s3a://raw-zone/dim_symbol.csv   # bảng Iceberg spark_*
bash analytics/pipeline.sh serve                                                      # Kafka -> Redis, chạy một lần
kubectl -n lakehouse port-forward svc/grafana-service 3000:3000                       # admin / grafana123 (demo)
```

- `analytics` chạy `spark-jobs/analytics_job.py`: window, broadcast join, sort-merge join, pivot,
  UDF, cache và in kế hoạch thực thi vào log.
- `serve` chạy `spark-jobs/serve_redis.py`: Structured Streaming `update` mode, watermark,
  ghi cửa sổ 15 phút vào Redis. Redis chỉ là bộ đệm phục vụ; Iceberg vẫn là nguồn chính.
- Grafana tải plugin `redis-datasource` và `trino-datasource` ở lần khởi động đầu, nên pod cần Internet một lần.

Trạng thái: đã chạy trên cụm. `analytics`, `serve` chạy đạt; Grafana có hai datasource OK và 4 panel trả dữ liệu qua API.
Grafana dùng mật khẩu demo. `serve` chạy một lần (`availableNow`); bỏ `STREAM_AVAILABLE_NOW` để chạy liên tục.
