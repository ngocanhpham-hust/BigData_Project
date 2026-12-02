#!/usr/bin/env bash
# Chép image container giữa hai VM K3s qua mạng nội bộ (nhanh hơn kéo lại từ Internet).
# Dùng khi kubelet đã dọn image trên node storage (ImagePullBackOff / pod kéo lại rất chậm).
#   bash scripts/k3s-image-sync.sh docker.io/trinodb/trino:483 [compute->storage]
# Cần SSH bằng khóa tới hai VM. Đặt FROM_SSH / TO_SSH nếu tên hoặc IP khác.
set -euo pipefail
image="${1:?Usage: bash scripts/k3s-image-sync.sh IMAGE (ví dụ docker.io/library/stock-lakehouse-spark:3.5.1-iceberg1.5.2)}"
FROM_SSH="${FROM_SSH:-lakehouse-compute@192.168.1.36}"
TO_SSH="${TO_SSH:-lakehouse-storage@192.168.1.32}"
ssh -o BatchMode=yes "$TO_SSH" "sudo -n k3s crictl images 2>/dev/null | awk '{print \$1\":\"\$2}' | grep -qx '${image#docker.io/}' || sudo -n k3s crictl images 2>/dev/null | grep -q '${image##*/}'" \
  && { echo "image đã có trên $TO_SSH, bỏ qua"; exit 0; }
echo "chép $image từ $FROM_SSH sang $TO_SSH ..."
ssh -o BatchMode=yes "$FROM_SSH" \
  "sudo -n k3s ctr -n k8s.io images export - '$image' | ssh -o BatchMode=yes '$TO_SSH' 'sudo -n k3s ctr -n k8s.io images import -'"
echo "xong"
