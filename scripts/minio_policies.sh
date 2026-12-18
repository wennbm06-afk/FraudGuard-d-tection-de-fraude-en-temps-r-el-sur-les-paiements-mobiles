#!/usr/bin/env bash
# Crée les politiques et utilisateurs MinIO (moindre privilège). Usage : bash scripts/minio_policies.sh
# Les mots de passe des utilisateurs viennent de l'environnement (jamais dans le dépôt).
set -euo pipefail
: "${MINIO_ANALYST_PASSWORD:?définir MINIO_ANALYST_PASSWORD}"
: "${MINIO_PIPELINE_PASSWORD:?définir MINIO_PIPELINE_PASSWORD}"
export MSYS_NO_PATHCONV=1
C=fraudguard-minio-1
docker cp docker/minio/policies/. "$C":/tmp/policies
docker exec "$C" sh -c '
  mc alias set local http://127.0.0.1:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null
  mc admin policy create local analyst-gold-readonly /tmp/policies/analyst-gold-readonly.json
  mc admin policy create local pipeline-readwrite /tmp/policies/pipeline-readwrite.json'
docker exec -e P="$MINIO_ANALYST_PASSWORD" "$C" sh -c 'mc admin user add local analyst "$P" && mc admin policy attach local analyst-gold-readonly --user analyst || true'
docker exec -e P="$MINIO_PIPELINE_PASSWORD" "$C" sh -c 'mc admin user add local pipeline "$P" && mc admin policy attach local pipeline-readwrite --user pipeline || true'
echo "Politiques appliquées : analyst (Gold en lecture seule), pipeline (lecture/écriture)."
