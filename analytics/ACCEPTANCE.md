# Bằng chứng nghiệm thu

Phiên bản sản phẩm ghi theo SHA của main sau khi merge ba PR.

| Hạng mục | Bằng chứng cần lưu | Kết quả cụm thật |
|---|---|---|
| K3s ba VM | Danh sách node Ready và pod theo node | Chờ chạy |
| Storage | MinIO/PostgreSQL trên worker storage, 3 bucket và PVC Bound | Chờ chạy |
| Batch | Số dòng mẫu, dòng được nhận, count từ Trino | Chờ chạy |
| dbt | Kết quả seed/run/test, truy vấn MA và thanh khoản | Chờ chạy |
| Kafka/Spark | Số dòng raw và minute, đối chiếu lần chạy lại cùng checkpoint | Chờ chạy |
| NiFi/API | Flow, URL nguồn đã thống nhất, dữ liệu xuất hiện trong Kafka | Chờ chạy |
| Airflow | Ba task trong DAG demo hoàn thành | Chờ chạy |
| Catalog | Trino metadata và lineage có thể xem trong OpenMetadata | Chờ chạy |
| Giá ngày đầy đủ | 4.048.907 dòng đầu vào, số dòng hợp lệ và số dòng tại Trino | Chờ chạy |
| Nến phút đầy đủ | 30.000.000 ở Kafka, raw và minute; cùng kết quả sau restart | Chờ chạy |
| Tài nguyên | Thời gian, đỉnh RAM, CPU và dung lượng trước/sau trên từng máy | Chờ chạy |

Chụp ảnh và lưu log do nhóm tạo để đưa vào báo cáo và slide. Giữ địa chỉ
riêng, token, kubeconfig và thông tin đăng nhập ở ngoài bộ bàn giao.
