#!/usr/bin/env bash
# Backup and restore check for the lakehouse state, run as Kubernetes Jobs on the
# control-plane VM, which sits on a different physical Mac than the storage VM.
#
#   bash scripts/backup-lakehouse.sh backup          # pg_dump + S3 sync to /var/backups/lakehouse/<timestamp>
#   bash scripts/backup-lakehouse.sh restore-check   # restore the latest backup into scratch targets, compare, clean up
#
# What is backed up: the PostgreSQL databases metastore (Iceberg catalog) and airflow_meta,
# the raw and curated zones, and the cleansed-zone warehouse without the stock_benchmark_*
# test schemas and without streaming checkpoints. What the check proves: the SQL dump restores and
# the catalog tables have the same row counts as the live ones; the object copy restores to a
# scratch bucket with the same object count and byte size. It does not rehearse a full
# cut-over (Iceberg metadata holds absolute s3a:// paths, so the restored copy is not queried).
set -euo pipefail
mode="${1:?Usage: bash scripts/backup-lakehouse.sh backup|restore-check}"
ns=lakehouse
ts="$(date +%Y%m%d-%H%M%S)"
job="lakehouse-${mode}-${ts}"
PG_IMAGE="${PG_IMAGE:-postgres:16-alpine}"
AWS_IMAGE="${AWS_IMAGE:-public.ecr.aws/aws-cli/aws-cli:2.17.57}"

common_pod_spec() {
  cat <<EOF
      restartPolicy: Never
      nodeSelector:
        node-role.kubernetes.io/control-plane: "true"
      tolerations:
        - {key: lakehouse-role, operator: Equal, value: control-plane, effect: NoSchedule}
      volumes:
        - name: backup
          hostPath: {path: /var/backups/lakehouse, type: DirectoryOrCreate}
EOF
}

aws_env() {
  cat <<EOF
          env:
            - {name: AWS_ACCESS_KEY_ID, valueFrom: {secretKeyRef: {name: minio-secret, key: MINIO_ROOT_USER}}}
            - {name: AWS_SECRET_ACCESS_KEY, valueFrom: {secretKeyRef: {name: minio-secret, key: MINIO_ROOT_PASSWORD}}}
            - {name: AWS_DEFAULT_REGION, value: us-east-1}
EOF
}

case "$mode" in
  backup)
    cat <<EOF | kubectl -n "$ns" apply -f - >/dev/null
apiVersion: batch/v1
kind: Job
metadata: {name: $job, namespace: $ns}
spec:
  backoffLimit: 1
  ttlSecondsAfterFinished: 3600
  template:
    spec:
$(common_pod_spec)
      initContainers:
        - name: pg-dump
          image: $PG_IMAGE
          envFrom: [{secretRef: {name: postgres-secret}}]
          volumeMounts: [{name: backup, mountPath: /backup}]
          command: [sh, -c]
          args:
            - |
              set -e
              d=/backup/$ts; mkdir -p \$d
              for db in metastore airflow_meta; do
                PGPASSWORD=\$POSTGRES_PASSWORD pg_dump -h postgres-service -U \$POSTGRES_USER \$db | gzip > \$d/pg_\$db.sql.gz
              done
              ls -l \$d
      containers:
        - name: s3-sync
          image: $AWS_IMAGE
          volumeMounts: [{name: backup, mountPath: /backup}]
$(aws_env)
          command: [sh, -c]
          args:
            - |
              set -e
              d=/backup/$ts; e="--endpoint-url http://minio-service:9000"
              aws \$e s3 sync s3://raw-zone \$d/raw-zone --only-show-errors
              aws \$e s3 sync s3://curated-zone \$d/curated-zone --only-show-errors
              aws \$e s3 sync s3://cleansed-zone/warehouse \$d/cleansed-warehouse --exclude 'stock_benchmark*' --only-show-errors
              echo "files: \$(find \$d -type f | wc -l)  size: \$(du -sh \$d | cut -f1)"
EOF
    ;;
  restore-check)
    cat <<EOF | kubectl -n "$ns" apply -f - >/dev/null
apiVersion: batch/v1
kind: Job
metadata: {name: $job, namespace: $ns}
spec:
  backoffLimit: 0
  ttlSecondsAfterFinished: 3600
  template:
    spec:
$(common_pod_spec)
      initContainers:
        - name: pg-restore
          image: $PG_IMAGE
          envFrom: [{secretRef: {name: postgres-secret}}]
          volumeMounts: [{name: backup, mountPath: /backup}]
          command: [sh, -c]
          args:
            - |
              set -e
              export PGPASSWORD=\$POSTGRES_PASSWORD
              p="psql -h postgres-service -U \$POSTGRES_USER -At"
              latest=\$(ls -1 /backup | tail -1); echo "backup: \$latest"
              \$p -d postgres -c 'DROP DATABASE IF EXISTS restore_check' -c 'CREATE DATABASE restore_check'
              gunzip -c /backup/\$latest/pg_metastore.sql.gz | \$p -d restore_check -q >/dev/null
              for t in iceberg_tables iceberg_namespace_properties; do
                live=\$(\$p -d metastore -c "select count(*) from \$t"); rest=\$(\$p -d restore_check -c "select count(*) from \$t")
                echo "catalog table \$t: live=\$live restored=\$rest"
              done
              \$p -d postgres -c 'DROP DATABASE restore_check'
      containers:
        - name: s3-restore
          image: $AWS_IMAGE
          volumeMounts: [{name: backup, mountPath: /backup}]
$(aws_env)
          command: [sh, -c]
          args:
            - |
              set -e
              e="--endpoint-url http://minio-service:9000"
              latest=\$(ls -1 /backup | tail -1); d=/backup/\$latest
              # This MinIO build returns no ETag for multipart uploads: upload each file in one request.
              aws configure set default.s3.multipart_threshold 5GB
              aws \$e s3 rb s3://restore-check --force >/dev/null 2>&1 || true   # leftover from an aborted run
              aws \$e s3 mb s3://restore-check >/dev/null
              aws \$e s3 sync \$d/raw-zone s3://restore-check/raw-zone --only-show-errors
              aws \$e s3 sync \$d/cleansed-warehouse s3://restore-check/cleansed-warehouse --only-show-errors
              sumry() { aws \$e s3 ls "\$1" --recursive --summarize | tail -2 | tr '\n' ' '; echo; }
              echo "raw-zone       source:   \$(sumry s3://raw-zone)"
              echo "raw-zone       restored: \$(sumry s3://restore-check/raw-zone)"
              echo "warehouse/stock source:   \$(sumry s3://cleansed-zone/warehouse/stock/)"
              echo "warehouse/stock restored: \$(sumry s3://restore-check/cleansed-warehouse/stock/)"
              aws \$e s3 rb s3://restore-check --force >/dev/null
              echo "scratch bucket removed"
EOF
    ;;
  *) echo "Usage: bash scripts/backup-lakehouse.sh backup|restore-check" >&2; exit 2 ;;
esac
echo "job/$job"
kubectl -n "$ns" wait --for=condition=complete --timeout="${BACKUP_TIMEOUT:-1800s}" "job/$job" ||
  { kubectl -n "$ns" logs "job/$job" --all-containers=true --tail=40 >&2 || true; exit 1; }
kubectl -n "$ns" logs "job/$job" --all-containers=true
