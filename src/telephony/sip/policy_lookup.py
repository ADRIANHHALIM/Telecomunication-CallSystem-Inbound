import asyncio
from decimal import Decimal
from typing import Any

import pyodbc

from config.settings import (
    DB_DRIVER,
    DB_NAME,
    DB_PASSWORD,
    DB_PORT,
    DB_SERVER,
    DB_TDS_VERSION,
    DB_TIMEOUT,
    DB_USER,
)
from observability.logging import get_logger

logger = get_logger(__name__)

_CONN_STR = (
    f"DRIVER={{{DB_DRIVER}}};"
    f"SERVER={DB_SERVER};"
    f"PORT={DB_PORT};"
    f"DATABASE={DB_NAME};"
    f"UID={DB_USER};"
    f"PWD={DB_PASSWORD};"
    f"TDS_Version={DB_TDS_VERSION};"
)

_SQL = """
SELECT [ID]
      ,[NomorPolis]
      ,[NamaNasabah]
      ,[NomorTelepon]
      ,[Email]
      ,[Alamat]
      ,[NomorKTP]
      ,[JenisAsuransi]
      ,[TanggalMulaiPolis]
      ,[Premi]
  FROM [livekit].[dbo].[DataPolis]
 WHERE [NomorTelepon] = ?
"""


def _to_json_safe(value: Any) -> Any:
    if value is None:
        return None
    if isinstance(value, Decimal):
        return str(value)
    if hasattr(value, "isoformat"):
        return value.isoformat()
    return value


def _lookup_sync(phone: str) -> dict[str, Any] | None:
    try:
        with pyodbc.connect(_CONN_STR, timeout=DB_TIMEOUT) as conn:
            cursor = conn.cursor()
            cursor.execute(_SQL, phone)
            row = cursor.fetchone()
            if not row:
                return None
            columns = [desc[0] for desc in cursor.description]
            return {col: _to_json_safe(val) for col, val in zip(columns, row)}
    except Exception:
        logger.exception("DB lookup failed | phone=%s", phone)
        return None


async def lookup_policy_by_phone(phone: str) -> dict[str, Any] | None:
    if not phone:
        return None
    data = await asyncio.to_thread(_lookup_sync, phone)
    if data:
        logger.info(
            "Policy found | phone=%s | nomorPolis=%s | nama=%s",
            phone,
            data.get("NomorPolis"),
            data.get("NamaNasabah"),
        )
    else:
        logger.warning("Policy not found | phone=%s", phone)
    return data