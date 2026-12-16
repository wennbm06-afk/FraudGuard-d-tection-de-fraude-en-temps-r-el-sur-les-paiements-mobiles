"""Configuration Superset : métadonnées dans la base PostgreSQL `superset`, secrets via l'environnement."""

import os

SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]
SQLALCHEMY_DATABASE_URI = (
    f"postgresql+psycopg2://{os.environ['POSTGRES_USER']}:{os.environ['POSTGRES_PASSWORD']}"
    f"@postgres:5432/superset"
)
# Instance mono-utilisateur de démonstration : cache simple en mémoire.
CACHE_CONFIG = {"CACHE_TYPE": "SimpleCache", "CACHE_DEFAULT_TIMEOUT": 300}
WTF_CSRF_ENABLED = True
ROW_LIMIT = 50000
