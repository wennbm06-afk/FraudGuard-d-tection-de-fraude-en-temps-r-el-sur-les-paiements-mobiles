#!/usr/bin/env bash
# Vérifie l'état des services FraudGuard lancés (tous profils confondus) :
#   1. santé Docker (healthcheck) de chaque conteneur ;
#   2. tests fonctionnels des services présents (Kafka, Connect, PostgreSQL, MinIO, MLflow, ...) ;
#   3. consommation mémoire (docker stats).
# Usage : bash scripts/check_infra.sh   (code retour 1 si un contrôle échoue)
set -uo pipefail
cd "$(dirname "$0")/.."

COMPOSE=(docker compose --env-file .env)
GREEN=$'\e[32m'; RED=$'\e[31m'; YELLOW=$'\e[33m'; RESET=$'\e[0m'
FAILED=0

ok()   { printf '  %s[OK]%s   %s\n' "$GREEN" "$RESET" "$1"; }
ko()   { printf '  %s[KO]%s   %s\n' "$RED" "$RESET" "$1"; FAILED=1; }
info() { printf '  %s[..]%s   %s\n' "$YELLOW" "$RESET" "$1"; }

# Exécute une commande dans un service et affiche OK/KO.
check_exec() {
  local label="$1" service="$2"; shift 2
  # MSYS_NO_PATHCONV : sous Git Bash, ne pas convertir /opt/... en C:/... dans la commande du conteneur
  if MSYS_NO_PATHCONV=1 "${COMPOSE[@]}" exec -T "$service" "$@" >/dev/null 2>&1; then ok "$label"; else ko "$label"; fi
}

# Teste une URL depuis l'hôte.
check_http() {
  local label="$1" url="$2"
  if curl -fs -o /dev/null --max-time 5 "$url"; then ok "$label ($url)"; else ko "$label ($url)"; fi
}

mapfile -t ROWS < <("${COMPOSE[@]}" ps -a --format '{{.Service}}|{{.State}}|{{.Health}}|{{.ExitCode}}' 2>/dev/null)
if [ "${#ROWS[@]}" -eq 0 ]; then
  echo "Aucun service lancé. Exemple : .\\tasks.ps1 up-core (Windows) ou make up-core"
  exit 1
fi

echo "== Santé des conteneurs"
declare -A RUNNING=()
for row in "${ROWS[@]}"; do
  IFS='|' read -r svc state health code <<<"$row"
  case "$svc" in
    minio-init|airflow-init|om-migrate)  # jobs ponctuels : doivent finir avec le code 0
      if [ "$state" = "exited" ] && [ "$code" = "0" ]; then ok "$svc (job terminé)";
      elif [ "$state" = "running" ]; then info "$svc (job en cours)";
      else ko "$svc (état=$state, code=$code)"; fi ;;
    *)
      if [ "$state" = "running" ] && { [ "$health" = "healthy" ] || [ -z "$health" ]; }; then
        ok "$svc (${health:-running})"; RUNNING[$svc]=1
      elif [ "$health" = "starting" ]; then info "$svc (démarrage en cours, relancer dans 30 s)"; FAILED=1
      else ko "$svc (état=$state, santé=${health:-n/a})"; fi ;;
  esac
done

echo "== Tests fonctionnels"
if [ -n "${RUNNING[kafka]:-}" ]; then
  # Heap réduit pour l'outil CLI : ne pas dépasser le mem_limit du broker
  check_exec "Kafka : API broker (KRaft) répond" kafka \
    env KAFKA_HEAP_OPTS=-Xmx96m /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server localhost:29092
  # Listener externe vu depuis l'hôte (celui qu'utilisent le producteur et Spark)
  PY=$(ls .venv/Scripts/python.exe .venv/bin/python 2>/dev/null | head -1)
  if [ -n "$PY" ]; then
    if "$PY" -c "from confluent_kafka.admin import AdminClient; \
AdminClient({'bootstrap.servers': '127.0.0.1:9092'}).list_topics(timeout=10)" >/dev/null 2>&1; then
      ok "Kafka : listener externe 127.0.0.1:9092 joignable depuis l'hôte"
    else ko "Kafka : listener externe 127.0.0.1:9092 injoignable depuis l'hôte"; fi
  fi
fi
if [ -n "${RUNNING[connect]:-}" ]; then
  if curl -fs --max-time 5 http://127.0.0.1:8083/connector-plugins | grep -q 'PostgresConnector'; then
    ok "Kafka Connect : plugin Debezium PostgresConnector disponible"
  else ko "Kafka Connect : plugin PostgresConnector absent"; fi
fi
if [ -n "${RUNNING[postgres]:-}" ]; then
  PG_USER=$(grep -E '^POSTGRES_USER=' .env | cut -d= -f2)
  WAL=$("${COMPOSE[@]}" exec -T postgres psql -U "$PG_USER" -d postgres -tAc 'SHOW wal_level' 2>/dev/null | tr -d '[:space:]')
  [ "$WAL" = "logical" ] && ok "PostgreSQL : wal_level=logical" || ko "PostgreSQL : wal_level=$WAL"
  DBS=$("${COMPOSE[@]}" exec -T postgres psql -U "$PG_USER" -d postgres -tAc \
    "SELECT string_agg(datname, ',' ORDER BY datname) FROM pg_database WHERE datname IN ('bank','airflow','mlflow','superset')" 2>/dev/null | tr -d '[:space:]')
  [ "$DBS" = "airflow,bank,mlflow,superset" ] && ok "PostgreSQL : bases $DBS" || ko "PostgreSQL : bases trouvées '$DBS'"
fi
if [ -n "${RUNNING[minio]:-}" ]; then
  check_http "MinIO : API S3" "http://127.0.0.1:9000/minio/health/live"
  if "${COMPOSE[@]}" logs minio-init 2>/dev/null | grep -q 'lakehouse/'; then
    ok "MinIO : bucket lakehouse présent"
  else ko "MinIO : bucket lakehouse introuvable (voir: docker compose logs minio-init)"; fi
fi
[ -n "${RUNNING[kafka-ui]:-}" ]     && check_http "Kafka UI" "http://127.0.0.1:8085/actuator/health"
[ -n "${RUNNING[mlflow]:-}" ]       && check_http "MLflow" "http://127.0.0.1:5000/health"
[ -n "${RUNNING[airflow]:-}" ]      && check_http "Airflow" "http://127.0.0.1:8080/health"
[ -n "${RUNNING[superset]:-}" ]     && check_http "Superset" "http://127.0.0.1:8088/health"
[ -n "${RUNNING[prometheus]:-}" ]   && check_http "Prometheus" "http://127.0.0.1:9090/-/healthy"
[ -n "${RUNNING[grafana]:-}" ]      && check_http "Grafana" "http://127.0.0.1:3000/api/health"
[ -n "${RUNNING[openmetadata]:-}" ] && check_http "OpenMetadata" "http://127.0.0.1:8586/healthcheck"

echo "== Mémoire (docker stats)"
mapfile -t IDS < <("${COMPOSE[@]}" ps -q 2>/dev/null)
if [ "${#IDS[@]}" -gt 0 ]; then
  docker stats --no-stream --format 'table {{.Name}}\t{{.MemUsage}}\t{{.MemPerc}}\t{{.CPUPerc}}' "${IDS[@]}"
fi

echo
if [ "$FAILED" -eq 0 ]; then echo "${GREEN}Tous les contrôles sont au vert.${RESET}"; else echo "${RED}Au moins un contrôle a échoué.${RESET}"; fi
exit "$FAILED"
