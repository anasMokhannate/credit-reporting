"""Superset configuration, mounted at /app/pythonpath/superset_config.py."""

import os

SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]

# Superset's own metadata database (not the warehouse it reports on).
SQLALCHEMY_DATABASE_URI = os.environ["SUPERSET_DB_URI"]
