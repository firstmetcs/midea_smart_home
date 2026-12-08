"""Runtime Midea washer fault dictionary.

Fetches the official Midea cloud fault dictionary (public OSS config5.0.json),
caches it under .storage/<DOMAIN>/fault_dictionary.json and translates raw
error_code values into panel codes with short descriptions.

Translation chain (verified for DB against the T0xDB weex plugin):
    raw decimal -> "E" + hex(raw).upper() -> dictionary entry -> panel code

DA (top-load) is intentionally excluded: its dictionary mixes E/C/F series
that collide on the same decimal value (E1/C1/F1 all -> 1), so the raw
error_code cannot be disambiguated.
"""

import asyncio
import json
import logging
import re
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Optional

from aiohttp import ClientError, ClientTimeout

from homeassistant.core import HomeAssistant
from homeassistant.helpers.aiohttp_client import async_get_clientsession

from .const import DOMAIN

_LOGGER = logging.getLogger(__name__)

OSS_URLS = (
    "https://ismart.zhinengxiyifang.cn/midea_json_new/config5.0.json",
    "https://wmspecs.oss-cn-hangzhou.aliyuncs.com/midea_json_new/config5.0.json",
)
DICT_TYPES = ("DB", "DC")
CODE_RE = re.compile(r"^E[0-9A-Fa-f]+$")
PREFIXES = ("检测到您家的", "检测到您的", "检测到")
REFRESH_INTERVAL = timedelta(days=7)
FETCH_TIMEOUT = ClientTimeout(total=10)

def short_desc(message: str) -> str:
    """First clause of the official message with boilerplate prefixes removed."""
    first = re.split(r"[，。；]", message, maxsplit=1)[0]
    for prefix in PREFIXES:
        if first.startswith(prefix):
            first = first[len(prefix):]
            break
    return first

def parse_fault_dict(config: dict) -> dict[str, dict[int, dict]]:
    """Return {family: {decimal: {internal, display, message}}} from the OSS json."""
    tables: dict[str, dict[int, dict]] = {}
    for dict_type in DICT_TYPES:
        table: dict[int, dict] = {}
        for code, info in (config.get("fault_warn", {}).get(dict_type) or {}).items():
            if not CODE_RE.match(code):
                continue
            table[int(code[1:], 16)] = {
                "internal": code.upper(),
                "display": info.get("errorCode", code),
                "message": info.get("errorMsg", ""),
            }
        tables[dict_type] = table
    return tables

def infer_fault_dict(translation_key, device_type) -> Optional[str]:
    """Return the dictionary family for an error_code sensor, or None.

    1. Only error_code-family entities translate (translation_key contains
       "error_code"); everything else passes the raw value through.
    2. Drum prefixes on dual-drum (0xD9) mappings win: db_* -> "DB",
       dc_* -> "DC" (db_error_code_b/l/r, dc_error_code_t).
    3. Otherwise the family is derived from the device type ("0xDB" -> "DB");
       unknown families such as "0xDA" fall back to raw passthrough.
    """
    if not translation_key or "error_code" not in translation_key:
        return None
    if translation_key.startswith("db_"):
        return "DB"
    if translation_key.startswith("dc_"):
        return "DC"
    if isinstance(device_type, str) and device_type.startswith("0x"):
        candidate = device_type[2:].upper()
        if candidate in DICT_TYPES:
            return candidate
    return None


class FaultDictionary:
    """Fault dictionary backed by a local cache file with OSS refresh."""

    def __init__(self) -> None:
        self._tables: dict[str, dict[int, dict]] = {}
        self._lock = asyncio.Lock()

    @property
    def loaded(self) -> bool:
        return bool(self._tables)

    def has(self, dict_key: str) -> bool:
        return bool(self._tables.get(dict_key))

    def translate(self, dict_key: str, raw, zh: bool = True) -> tuple[str, Optional[dict]]:
        """Translate a raw error_code value into (state text, attributes)."""
        unknown = "未知" if zh else "Unknown"
        if isinstance(raw, bool) or (isinstance(raw, float) and not raw.is_integer()):
            return unknown, {"raw": raw}
        try:
            value = int(raw)
        except (TypeError, ValueError):
            return unknown, {"raw": raw}
        if value == 0:
            return ("无故障" if zh else "No fault"), {"raw": raw}
        entry = self._tables[dict_key].get(value)
        if entry is None:
            return unknown, {"raw": value}
        if zh:
            short = short_desc(entry["message"])
            state = f"{entry['display']} · {short}" if short else entry["display"]
        else:
            state = entry["display"]
        return state, {
            "raw": value,
            "internal_code": entry["internal"],
            "display_code": entry["display"],
            "description": entry["message"],
        }

    async def async_load(self, hass: HomeAssistant) -> None:
        """Load the cached dictionary, refreshing from OSS when stale or missing."""
        async with self._lock:
            cache_path = Path(
                hass.config.path(".storage", DOMAIN, "fault_dictionary.json")
            )
            fetched_at: Optional[datetime] = None
            if cache_path.exists():
                try:
                    cached = json.loads(
                        await hass.async_add_executor_job(cache_path.read_text, "utf-8")
                    )
                    fetched_at = datetime.fromisoformat(cached["fetched_at"])
                    self._tables = {
                        family: {int(dec): entry for dec, entry in table.items()}
                        for family, table in cached["types"].items()
                    }
                    _LOGGER.info(
                        "fault dictionary cache loaded: fetched_at=%s entries=%s",
                        fetched_at,
                        {family: len(table) for family, table in self._tables.items()},
                    )
                except (OSError, ValueError, KeyError) as e:
                    _LOGGER.warning("fault dictionary cache unreadable: %s", e)
                    self._tables = {}
            if (
                self._tables
                and fetched_at is not None
                and datetime.now(tz=UTC) - fetched_at < REFRESH_INTERVAL
            ):
                return
            config = await self._async_fetch(hass)
            if config is None:
                _LOGGER.warning(
                    "fault dictionary refresh failed, using cached data=%s",
                    bool(self._tables),
                )
                return
            self._tables = parse_fault_dict(config)
            cache_path.parent.mkdir(parents=True, exist_ok=True)
            payload = json.dumps(
                {
                    "fetched_at": datetime.now(tz=UTC).isoformat(),
                    "types": self._tables,
                },
                ensure_ascii=False,
            )
            await hass.async_add_executor_job(cache_path.write_text, payload, "utf-8")
            _LOGGER.info(
                "fault dictionary refreshed from OSS: entries=%s",
                {family: len(table) for family, table in self._tables.items()},
            )

    async def _async_fetch(self, hass: HomeAssistant) -> Optional[dict]:
        session = async_get_clientsession(hass)
        for url in OSS_URLS:
            try:
                async with session.get(url, timeout=FETCH_TIMEOUT) as resp:
                    if resp.status == 200:
                        return await resp.json(content_type=None)
                    _LOGGER.warning(
                        "fault dictionary fetch failed: url=%s status=%s",
                        url,
                        resp.status,
                    )
            except (TimeoutError, ClientError) as e:
                _LOGGER.warning(
                    "fault dictionary fetch error: url=%s error=%s", url, e
                )
        return None

async def async_get_fault_dictionary(hass: HomeAssistant) -> FaultDictionary:
    """Return the shared FaultDictionary, loading it on first use."""
    shared = hass.data.setdefault(DOMAIN, {})
    dictionary = shared.get("fault_dictionary")
    if dictionary is None:
        dictionary = FaultDictionary()
        shared["fault_dictionary"] = dictionary
    if not dictionary.loaded:
        await dictionary.async_load(hass)
    return dictionary
