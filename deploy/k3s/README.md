# K3s: ba VM trên hai Mac

Cụm gồm ba VM Ubuntu Server ARM64 chạy trên hai Mac Apple Silicon: MacBook Air chạy VM master,
MacBook Pro chạy hai VM worker (storage và compute). Mỗi VM có hostname riêng.
Kết nối các VM bằng mạng bridged hoặc mạng riêng có định tuyến hai chiều.
Kiểm tra cổng K3s theo <https://docs.k3s.io/installation/requirements#networking>.

| VM (nhãn) | Máy chủ | vCPU | RAM | Chạy |
|---|---|---:|---:|---|
| `lakehouse-master` (control plane, có taint) | MacBook Air | 4 | 1,6 GB | K3s server, không chạy ứng dụng |
| `lakehouse-storage` (`lakehouse-role=storage`) | MacBook Pro | 4 | 7 GB | MinIO, PostgreSQL, Kafka, NiFi, Trino coordinator, Spark driver, Redis, Grafana, Prometheus |
| `lakehouse-compute` (`lakehouse-role=compute`) | MacBook Pro | 6 | 5 GB | K3s agent, Spark executor (2 GiB heap), Trino worker |

Số liệu trên là cấu hình VM đã dùng khi nghiệm thu (xem `analytics/ACCEPTANCE.md`);
địa chỉ IP của VM có thể đổi khi router cấp lại. Dung lượng đĩa VM là điểm sát: kiểm tra
`df -h` trong từng VM sau khi cài và sau khi import image. Mức giới hạn 4 GiB của
emptyDir giúp phát hiện tác vụ tràn đĩa, và cần theo dõi lượng sử dụng thực tế trong VM;
cụm có cảnh báo đĩa trên 80% (`deploy/k3s/monitoring`).

## Dựng cụm

1. Cài cùng phiên bản K3s trên ba VM theo <https://docs.k3s.io/quick-start>.
   Dùng K3s server ở master và hai agent. Giữ token và kubeconfig ở máy
   vận hành. Nếu phù hợp với cụm mới, tắt các addon Traefik và ServiceLB
   bằng tùy chọn K3s `disable`; các dịch vụ demo dùng port-forward.
2. Kiểm tra `kubectl --context CONTEXT get nodes -o wide`. Taint master bằng
   `kubectl --context CONTEXT taint node MASTER lakehouse-role=control-plane:NoSchedule`.
   Gắn nhãn `lakehouse-role=storage` cho VM storage và `lakehouse-role=compute`
   cho VM compute.
3. Build ở nơi có Docker (máy host hoặc ngay trong VM). Chạy `bash deploy/k3s/build-images.sh arm64`.
   Khi VM cho phép lệnh `sudo -n k3s ctr images import -` qua SSH, truyền image
   trực tiếp để tránh giữ archive trên VM:

   ```bash
   docker save stock-lakehouse-minio:2024-06-13 stock-lakehouse-spark:3.5.1-iceberg1.5.2 \
     | ssh USER@IP_STORAGE 'sudo -n k3s ctr images import -'
   docker save stock-lakehouse-spark:3.5.1-iceberg1.5.2 \
     | ssh USER@IP_COMPUTE 'sudo -n k3s ctr images import -'
   ```

   Nếu VM cần nhập mật khẩu sudo, giữ archive ở máy build, rồi import
   từ terminal VM sau khi chuyển file. Worker compute chỉ cần image Spark.
   Kiểm tra bằng `sudo k3s ctr images ls` trong từng VM.
4. Tạo namespace bằng `kubectl --context CONTEXT apply -f k8s/00-namespace.yaml`.
   Tạo hai Secret trong namespace lakehouse theo tên/key của `k8s/02-secrets.yaml`
   với giá trị của môi trường. File repo chứa dữ liệu đăng nhập demo.
5. Chạy `bash deploy/k3s/apply.sh CONTEXT`. Kiểm tra pod, PVC và Job tạo bucket.

Các Job K3s dùng ConfigMap `spark-config-k3s` để đưa executor lên worker compute
và giới hạn file tạm. Các lệnh benchmark đã chọn cấu hình này. Khi gọi Spark
trực tiếp, đặt `SPARK_DRIVER_NODE_ROLE=storage` trước lệnh
`bash scripts/spark-k8s.sh ...`. Kiểm tra vị trí pod bằng
`kubectl -n lakehouse get pods -o wide`.

`make cluster-up`, `make k8s-apply` và `bash scripts/spark-k8s.sh apply` thuộc
quy trình k3d một máy. Cụm ba VM dùng các lệnh triển khai trong tài liệu này.

PVC local-path gắn với worker storage. Cụm có một control plane, và dữ liệu
benchmark tồn tại trên ổ của VM storage.
