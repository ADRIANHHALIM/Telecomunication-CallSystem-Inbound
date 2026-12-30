# config/database.py
import os

"""Backward-compat wrapper. Sumber utama: config.settings."""

from config.settings import DB_NAME, DB_PASSWORD, DB_SERVER, DB_USER  # noqa: F401

DB_SERVER = os.getenv("DB_SERVER", "10.10.10.133")
DB_NAME = os.getenv("DB_NAME", "livekit")
DB_USER = os.getenv("DB_USER", "sa")
DB_PASSWORD = os.getenv("DB_PASSWORD", "cisco12345")