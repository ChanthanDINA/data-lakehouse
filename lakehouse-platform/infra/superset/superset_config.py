"""Superset configuration (loaded from /app/pythonpath)."""
import os

SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]
SQLALCHEMY_DATABASE_URI = (
    f"postgresql+psycopg2://superset:{os.environ['PLATFORM_DB_PASSWORD']}@platform-db:5432/superset"
)

FEATURE_FLAGS = {
    "DASHBOARD_RBAC": True,           # dashboard access controlled by roles
    "ENABLE_TEMPLATE_PROCESSING": False,
}

# Results/metadata cache kept in-process for a single-node lab
CACHE_CONFIG = {"CACHE_TYPE": "SimpleCache", "CACHE_DEFAULT_TIMEOUT": 300}
DATA_CACHE_CONFIG = CACHE_CONFIG

# Only the curated Trino connection is allowed; no file uploads into the warehouse
PREVENT_UNSAFE_DB_CONNECTIONS = True
ALLOWED_USER_CSV_SCHEMA_FUNC = lambda database, user: []  # noqa: E731

# Plain-HTTP lab deployment behind localhost; enable Talisman + HTTPS in production
TALISMAN_ENABLED = False
WTF_CSRF_ENABLED = True
SESSION_COOKIE_SAMESITE = "Lax"
