# K3s trên ba Mac với ổ trong

Ba Mac Apple Silicon dùng VM Ubuntu Server ARM64, với hostname khác nhau.
Kết nối các VM bằng mạng bridged hoặc mạng riêng có định tuyến hai chiều.
Kiểm tra cổng K3s theo <https://docs.k3s.io/installation/requirements#networking>.

| Máy | Trống trên host lúc lập kế hoạch | VM khởi điểm | Chạy trên máy |
|---|---:|---|---|
| MacBook Air M1 8 GB | 16 GiB | Dùng lại VM UTM, 2 vCPU và 2 GB RAM | K3s server, control plane |
| MacBook Pro M1 Pro 16 GB | 66 GiB | 4 vCPU, 8 GB RAM | MinIO, PostgreSQL, Kafka, Spark driver; Trino ở đợt riêng |
| MacBook Air M1 16 GB | 17 GiB | Ubuntu Server tối giản, 4 vCPU, 6 GB RAM; đĩa VM cấp phát động | K3s agent, một Spark executor 2 GiB heap |

Dung lượng 17 GiB trên worker compute là mức sát. Dùng VM cấp phát động,
kiểm tra `df -h` trên cả host và guest sau khi cài VM và sau khi import
image. Dùng Docker để build trên MacBook Pro; worker compute chạy containerd
bên trong VM. Nếu dung lượng còn quá ít để dành 4 GiB scratch và khoảng trống cho
macOS, tạm dừng trước benchmark. Mức giới hạn 4 GiB của emptyDir giúp phát
hiện tác vụ tràn đĩa, và cần theo dõi lượng sử dụng thực tế trên guest.

## Dựng cụm

1. Cài cùng phiên bản K3s trên ba VM theo <https://docs.k3s.io/quick-start>.
   Dùng K3s server ở master và hai agent. Giữ token và kubeconfig ở máy
   vận hành. Nếu phù hợp với cụm mới, tắt các addon Traefik và ServiceLB
   bằng tùy chọn K3s `disable`; các dịch vụ demo dùng port-forward.
2. Kiểm tra `kubectl --context CONTEXT get nodes -o wide`. Taint master bằng
   `kubectl --context CONTEXT taint node MASTER lakehouse-role=control-plane:NoSchedule`.
   Nhãn cho MacBook Pro là `lakehouse-role=storage`, MacBook Air 16 GB là
   `lakehouse-role=compute`.
3. Build trên MacBook Pro có Docker. Chạy `bash deploy/k3s/build-images.sh arm64`.
   Khi VM cho phép lệnh `sudo -n k3s ctr images import -` qua SSH, truyền image
   trực tiếp để tránh giữ archive trên VM:

   ```bash
   docker save stock-lakehouse-minio:2024-06-13 stock-lakehouse-spark:3.5.1-iceberg1.5.2 \
     | ssh USER@IP_STORAGE 'sudo -n k3s ctr images import -'
   docker save stock-lakehouse-spark:3.5.1-iceberg1.5.2 \
     | ssh USER@IP_COMPUTE 'sudo -n k3s ctr images import -'
   ```

   Nếu VM cần nhập mật khẩu sudo, giữ archive trên MacBook Pro, rồi import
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
quy trình k3d một máy. Cụm ba Mac dùng các lệnh triển khai trong tài liệu này.

PVC local-path gắn với worker storage. Cụm có một control plane, và dữ liệu
benchmark tồn tại trên ổ trong MacBook Pro.
