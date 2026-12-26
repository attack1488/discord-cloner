#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Discord Server Cloner — перенос структуры Discord-сервера
(роли, категории, каналы, права, эмодзи, название и иконка) на другой сервер.
"""

from __future__ import annotations

import asyncio
import base64
import json
import queue
import re
import sys
import threading
import time
from typing import Any, Callable, Dict, List, Optional, Tuple

try:
    import aiohttp
    import customtkinter as ctk
    import tkinter as tk
    from tkinter import messagebox
except ImportError as exc:
    raise SystemExit(
        f"Не установлены зависимости ({exc}). "
        "Выполните: pip install aiohttp customtkinter"
    )

API_BASE = "https://discord.com/api/v10"
CDN_BASE = "https://cdn.discordapp.com"
USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
)

# Палитра (как в Discord Multi-Sender)
BG = "#070b13"
CARD = "#0e1524"
BORDER = "#1c2b45"
INPUT_BG = "#0a111d"
TEXT = "#f1f5fb"
MUTED = "#8fa3c0"
PLACEHOLDER = "#5f718e"
BLUE = "#2563eb"
BLUE_HOVER = "#3b82f6"
RED = "#b91c1c"
RED_HOVER = "#dc2626"
LOG_BG = "#080d17"
ACCENT = "#7dd3fc"
ACCENT_BG = "#16233d"
OK_COLOR = "#4ade80"
ERR_COLOR = "#f87171"
WARN_COLOR = "#fbbf24"
INFO_COLOR = "#93c5fd"

PLACEHOLDER_GUILD = "— выберите сервер —"
SUPPORTED_CHANNEL_TYPES = {0, 2, 5, 13, 15, 16}

API_ERROR_TRANSLATIONS = {
    "Missing Access": "Нет доступа",
    "Missing Permissions": "Недостаточно прав",
    "Unauthorized": "Неавторизован",
    "401: Unauthorized": "Неверный токен",
    "Invalid Form Body": "Неверные данные запроса",
    "Unknown Channel": "Неизвестный канал",
    "Unknown Guild": "Неизвестный сервер",
    "Unknown User": "Неизвестный пользователь",
    "Unknown Role": "Неизвестная роль",
    "Unknown Emoji": "Неизвестный эмодзи",
}


def safe_int(value: Any, default: int = 0) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def parse_guild_id(
    text: str, mapping: Optional[Dict[str, str]] = None
) -> Optional[str]:
    """Достаёт ID сервера из выбранного пункта, числа или ссылки."""
    if not text:
        return None
    value = str(text).strip()
    if mapping and value in mapping:
        return mapping[value]
    if value.isdigit():
        return value
    match = re.search(r"discord(?:app)?\.com/channels/(\d+)", value)
    if match:
        return match.group(1)
    match = re.search(r"/channels/(\d+)", value)
    if match:
        return match.group(1)
    match = re.search(r"\b(\d{15,25})\b", value)
    if match:
        return match.group(1)
    return None


def format_api_error(status: int, body: str) -> str:
    detail = ""
    code: Any = None
    data: Any = None
    try:
        data = json.loads(body)
    except (json.JSONDecodeError, ValueError):
        data = None
    if isinstance(data, dict):
        message = data.get("message")
        if isinstance(message, str):
            detail = " ".join(message.split())
        code = data.get("code")
    if not detail:
        detail = " ".join(str(body).split())
    detail = API_ERROR_TRANSLATIONS.get(detail, detail)[:160]
    suffix = f" (код {code})" if code is not None else ""
    return f"HTTP {status}: {detail}{suffix}"


def make_data_uri(data: bytes, mime: str) -> str:
    encoded = base64.b64encode(data).decode("ascii")
    return f"data:{mime};base64,{encoded}"


async def stoppable_sleep(seconds: float, stop_event: threading.Event) -> bool:
    """Спит, но просыпается при остановке. True — остановлено."""
    deadline = time.monotonic() + max(0.0, seconds)
    while True:
        if stop_event.is_set():
            return True
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return False
        await asyncio.sleep(min(0.1, remaining))


async def read_retry_after(response: aiohttp.ClientResponse) -> float:
    wait = 1.0
    try:
        data = await response.json(content_type=None)
        if isinstance(data, dict) and "retry_after" in data:
            wait = float(data["retry_after"])
    except Exception:
        try:
            header = response.headers.get("Retry-After")
            if header:
                wait = float(header)
        except Exception:
            pass
    return min(max(0.5, wait), 60.0) + 0.25


async def api_request(
    session: aiohttp.ClientSession,
    method: str,
    url: str,
    headers: Dict[str, str],
    *,
    params: Optional[Dict[str, str]] = None,
    json_body: Any = None,
    stop_event: Optional[threading.Event] = None,
    on_retry: Optional[Callable[[float], None]] = None,
) -> Tuple[int, Any, Optional[str], bool]:
    """Запрос к Discord API с обработкой 429 и 5xx.

    Возвращает (status, data, error, stopped).
    """
    attempts = 0
    while True:
        if stop_event is not None and stop_event.is_set():
            return 0, None, "остановлено", True
        attempts += 1
        try:
            async with session.request(
                method, url, headers=headers, params=params, json=json_body
            ) as response:
                if response.status == 429:
                    wait = await read_retry_after(response)
                    if attempts > 7:
                        return 429, None, "слишком много запросов (429)", False
                    if on_retry is not None:
                        on_retry(wait)
                    if stop_event is not None:
                        if await stoppable_sleep(wait, stop_event):
                            return 0, None, "остановлено", True
                    else:
                        await asyncio.sleep(wait)
                    continue
                text = await response.text()
                if 200 <= response.status < 300:
                    if not text:
                        return response.status, None, None, False
                    try:
                        data = json.loads(text)
                    except json.JSONDecodeError:
                        data = text
                    return response.status, data, None, False
                if response.status >= 500 and attempts <= 3:
                    wait = 1.2 * attempts
                    if stop_event is not None:
                        if await stoppable_sleep(wait, stop_event):
                            return 0, None, "остановлено", True
                    else:
                        await asyncio.sleep(wait)
                    continue
                return (
                    response.status,
                    None,
                    format_api_error(response.status, text),
                    False,
                )
        except asyncio.TimeoutError:
            return 0, None, "таймаут запроса", False
        except aiohttp.ClientError as exc:
            return 0, None, f"сеть: {type(exc).__name__}: {exc}", False


async def detect_auth(
    session: aiohttp.ClientSession,
    token: str,
    stop_event: threading.Event,
    api_base: str = API_BASE,
) -> Tuple[Optional[Dict[str, str]], Optional[Dict[str, Any]], Optional[str]]:
    """Определяет тип токена (обычный или бот) и проверяет его через /users/@me."""
    token = (token or "").strip()
    if not token:
        return None, None, "токен не указан"
    if token.lower().startswith("bot "):
        candidates = [token]
    else:
        candidates = [token, "Bot " + token]
    base = api_base.rstrip("/")
    last_error: Optional[str] = None
    for auth in candidates:
        headers = {"Authorization": auth, "User-Agent": USER_AGENT}
        status, data, error, stopped = await api_request(
            session, "GET", f"{base}/users/@me", headers, stop_event=stop_event
        )
        if stopped:
            return None, None, "остановлено"
        if error is None and isinstance(data, dict):
            return headers, data, None
        last_error = error or f"HTTP {status}"
        if status not in (401, 403):
            break
    return None, None, last_error or "не удалось авторизоваться"


async def connect_account(
    session: aiohttp.ClientSession,
    token: str,
    stop_event: threading.Event,
    api_base: str = API_BASE,
) -> Tuple[
    Optional[Dict[str, str]],
    Optional[Dict[str, Any]],
    Optional[List[Dict[str, Any]]],
    Optional[str],
]:
    headers, user, error = await detect_auth(
        session, token, stop_event, api_base
    )
    if error:
        return None, None, None, error
    base = api_base.rstrip("/")
    status, data, err, stopped = await api_request(
        session,
        "GET",
        f"{base}/users/@me/guilds",
        headers or {},
        stop_event=stop_event,
    )
    if stopped:
        return headers, user, None, "остановлено"
    if err:
        return headers, user, None, f"Не удалось получить список серверов: {err}"
    if not isinstance(data, list):
        return headers, user, [], None
    guilds = [
        g for g in data if isinstance(g, dict) and str(g.get("id", ""))
    ]
    return headers, user, guilds, None


class ClonerError(Exception):
    pass


class _Stopped(Exception):
    pass


class ClonerEngine:
    """Переносит структуру сервера через Discord REST API."""

    def __init__(
        self,
        headers: Dict[str, str],
        stop_event: threading.Event,
        *,
        log: Optional[Callable[[str, str], None]] = None,
        status: Optional[Callable[[str], None]] = None,
        api_base: str = API_BASE,
        cdn_base: str = CDN_BASE,
    ) -> None:
        self.headers = headers
        self.stop_event = stop_event
        self._log_cb = log or (lambda text, tag="muted": None)
        self._status_cb = status or (lambda text: None)
        self.api_base = api_base.rstrip("/")
        self.cdn_base = cdn_base.rstrip("/")
        self.source_id = ""
        self.target_id = ""
        self.role_map: Dict[str, str] = {}
        self.channel_map: Dict[str, str] = {}
        self.stats: Dict[str, int] = {
            "roles": 0,
            "categories": 0,
            "channels": 0,
            "emojis": 0,
            "overwrites": 0,
            "deleted_channels": 0,
            "deleted_roles": 0,
            "skipped": 0,
            "errors": 0,
        }

    def _log(self, text: str, tag: str = "muted") -> None:
        self._log_cb(text, tag)

    def _status(self, text: str) -> None:
        self._status_cb(text)

    def _warn(self, text: str) -> None:
        self.stats["errors"] += 1
        self._log(text, "warn")

    def _check_stop(self) -> None:
        if self.stop_event.is_set():
            raise _Stopped()

    def _sleep(self, seconds: float) -> None:
        deadline = time.monotonic() + max(0.0, seconds)
        while True:
            self._check_stop()
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return
            time.sleep(min(0.1, remaining))
            self._check_stop()

    async def _sleep_async(self, seconds: float) -> None:
        if await stoppable_sleep(seconds, self.stop_event):
            raise _Stopped()

    async def _api(
        self,
        session: aiohttp.ClientSession,
        method: str,
        path: str,
        *,
        params: Optional[Dict[str, str]] = None,
        json_body: Any = None,
    ) -> Tuple[int, Any, Optional[str]]:
        url = path if path.startswith("http") else f"{self.api_base}{path}"
        status, data, error, stopped = await api_request(
            session,
            method,
            url,
            self.headers,
            params=params,
            json_body=json_body,
            stop_event=self.stop_event,
            on_retry=lambda wait: self._log(
                f"Лимит запросов Discord, пауза {wait:.1f} сек", "warn"
            ),
        )
        if stopped:
            raise _Stopped()
        return status, data, error

    async def _download(
        self, session: aiohttp.ClientSession, url: str
    ) -> Tuple[Optional[bytes], Optional[str]]:
        attempts = 0
        while True:
            self._check_stop()
            attempts += 1
            try:
                async with session.get(
                    url, headers={"User-Agent": USER_AGENT}
                ) as response:
                    if response.status == 200:
                        return await response.read(), None
                    if response.status == 429 and attempts <= 4:
                        wait = await read_retry_after(response)
                        await self._sleep_async(wait)
                        continue
                    return None, f"HTTP {response.status}"
            except asyncio.TimeoutError:
                return None, "таймаут загрузки"
            except aiohttp.ClientError as exc:
                return None, f"сеть: {type(exc).__name__}: {exc}"

    async def clone(
        self,
        session: aiohttp.ClientSession,
        source_id: str,
        target_id: str,
        options: Dict[str, bool],
    ) -> Dict[str, int]:
        self.source_id = str(source_id)
        self.target_id = str(target_id)
        if self.source_id == self.target_id:
            raise ClonerError("Исходный и целевой сервер совпадают")
        self.role_map = {}
        self.channel_map = {}
        self.stats = {key: 0 for key in self.stats}
        self._check_stop()

        self._status("Получение исходного сервера...")
        st, source, err = await self._api(
            session,
            "GET",
            f"/guilds/{self.source_id}",
            params={"with_counts": "true"},
        )
        if err or not isinstance(source, dict):
            raise ClonerError(
                f"Не удалось получить исходный сервер: {err or 'некорректный ответ'}"
            )
        self._check_stop()
        self._status("Получение целевого сервера...")
        st, target, err = await self._api(
            session, "GET", f"/guilds/{self.target_id}"
        )
        if err or not isinstance(target, dict):
            raise ClonerError(
                f"Не удалось получить целевой сервер: {err or 'некорректный ответ'}"
            )
        self._log(
            f"Источник: {source.get('name', self.source_id)} ({self.source_id})",
            "info",
        )
        self._log(
            f"Цель: {target.get('name', self.target_id)} ({self.target_id})",
            "info",
        )

        # Сначала читаем всё с исходного сервера, и только потом что-то меняем.
        source_roles: List[Dict[str, Any]] = []
        if isinstance(source.get("roles"), list):
            source_roles = [r for r in source["roles"] if isinstance(r, dict)]
        if options.get("roles") or options.get("overwrites"):
            self._check_stop()
            st, data, err = await self._api(
                session, "GET", f"/guilds/{self.source_id}/roles"
            )
            if err is None and isinstance(data, list):
                source_roles = [r for r in data if isinstance(r, dict)]
            elif err:
                self._log(f"Не удалось получить роли источника: {err}", "warn")

        source_channels: List[Dict[str, Any]] = []
        if options.get("channels"):
            self._check_stop()
            st, data, err = await self._api(
                session, "GET", f"/guilds/{self.source_id}/channels"
            )
            if err or not isinstance(data, list):
                raise ClonerError(
                    f"Не удалось получить каналы источника: {err or 'некорректный ответ'}"
                )
            source_channels = [c for c in data if isinstance(c, dict)]

        source_emojis: List[Dict[str, Any]] = []
        if options.get("emojis"):
            self._check_stop()
            st, data, err = await self._api(
                session, "GET", f"/guilds/{self.source_id}/emojis"
            )
            if err:
                self._warn(f"Не удалось получить эмодзи источника: {err}")
            elif isinstance(data, list):
                source_emojis = [e for e in data if isinstance(e, dict)]

        if options.get("cleanup"):
            await self._cleanup_target(session)
        if options.get("guild"):
            await self._clone_guild_info(session, source, target)
        if options.get("roles"):
            await self._clone_roles(session, source_roles)
        if options.get("channels"):
            await self._clone_channels(
                session, source_channels, options
            )
        if options.get("emojis"):
            await self._clone_emojis(session, source_emojis)
        self._check_stop()
        return dict(self.stats)

    async def _cleanup_target(self, session: aiohttp.ClientSession) -> None:
        self._status("Очистка целевого сервера...")
        self._log("Очистка цели: удаляю каналы и роли...", "warn")
        st, data, err = await self._api(
            session, "GET", f"/guilds/{self.target_id}/channels"
        )
        if err or not isinstance(data, list):
            self._warn(
                f"Очистка: не удалось получить каналы цели: {err or 'некорректный ответ'}"
            )
        else:
            deleted = 0
            for channel in data:
                if not isinstance(channel, dict):
                    continue
                self._check_stop()
                cid = str(channel.get("id", ""))
                if not cid:
                    continue
                st, _, err = await self._api(session, "DELETE", f"/channels/{cid}")
                if err:
                    self._warn(
                        f"Очистка: не удалось удалить канал "
                        f"«{channel.get('name', cid)}»: {err}"
                    )
                else:
                    deleted += 1
            self.stats["deleted_channels"] = deleted
            self._log(f"Очистка: удалено каналов — {deleted}", "info")

        st, data, err = await self._api(
            session, "GET", f"/guilds/{self.target_id}/roles"
        )
        if err or not isinstance(data, list):
            self._warn(
                f"Очистка: не удалось получить роли цели: {err or 'некорректный ответ'}"
            )
        else:
            deleted = 0
            for role in data:
                if not isinstance(role, dict):
                    continue
                rid = str(role.get("id", ""))
                if not rid or rid == self.target_id:
                    continue
                if role.get("managed"):
                    self._log(
                        f"Очистка: роль «{role.get('name', rid)}» управляется "
                        "интеграцией — пропущена",
                        "muted",
                    )
                    continue
                self._check_stop()
                st, _, err = await self._api(
                    session, "DELETE", f"/guilds/{self.target_id}/roles/{rid}"
                )
                if err:
                    self._warn(
                        f"Очистка: не удалось удалить роль "
                        f"«{role.get('name', rid)}»: {err}"
                    )
                else:
                    deleted += 1
            self.stats["deleted_roles"] = deleted
            self._log(f"Очистка: удалено ролей — {deleted}", "info")

    async def _clone_guild_info(
        self,
        session: aiohttp.ClientSession,
        source: Dict[str, Any],
        target: Dict[str, Any],
    ) -> None:
        self._status("Перенос названия и иконки...")
        src_name = str(source.get("name") or "").strip()
        if src_name and src_name != str(target.get("name", "")):
            self._check_stop()
            st, _, err = await self._api(
                session,
                "PATCH",
                f"/guilds/{self.target_id}",
                json_body={"name": src_name},
            )
            if err:
                self._warn(f"Не удалось переименовать сервер: {err}")
            else:
                self._log(f"Название сервера: {src_name}", "ok")

        icon_hash = source.get("icon")
        if icon_hash:
            self._check_stop()
            ext = "gif" if str(icon_hash).startswith("a_") else "png"
            url = (
                f"{self.cdn_base}/icons/{self.source_id}/{icon_hash}.{ext}?size=1024"
            )
            data, dl_err = await self._download(session, url)
            if not data:
                self._warn(f"Не удалось скачать иконку сервера: {dl_err}")
                return
            mime = "image/gif" if ext == "gif" else "image/png"
            st, _, err = await self._api(
                session,
                "PATCH",
                f"/guilds/{self.target_id}",
                json_body={"icon": make_data_uri(data, mime)},
            )
            if err:
                self._warn(f"Не удалось установить иконку сервера: {err}")
            else:
                self._log("Иконка сервера обновлена", "ok")

    async def _clone_roles(
        self,
        session: aiohttp.ClientSession,
        source_roles: List[Dict[str, Any]],
    ) -> None:
        self._status("Перенос ролей...")
        everyone = next(
            (
                r
                for r in source_roles
                if isinstance(r, dict) and str(r.get("id", "")) == self.source_id
            ),
            None,
        )
        if everyone is not None:
            self._check_stop()
            st, _, err = await self._api(
                session,
                "PATCH",
                f"/guilds/{self.target_id}/roles/{self.target_id}",
                json_body={"permissions": str(everyone.get("permissions", "0"))},
            )
            if err:
                self._warn(f"Не удалось обновить права @everyone: {err}")
            else:
                self._log("Права роли @everyone обновлены", "ok")

        roles = [
            r
            for r in source_roles
            if isinstance(r, dict) and str(r.get("id", "")) != self.source_id
        ]
        roles.sort(
            key=lambda r: (safe_int(r.get("position"), 0), str(r.get("id", "")))
        )
        total = len(roles)
        created: List[Tuple[int, str]] = []
        for index, role in enumerate(roles, 1):
            self._check_stop()
            name = str(role.get("name") or "role")
            if role.get("managed"):
                self.stats["skipped"] += 1
                self._log(
                    f"Роль «{name}» управляется интеграцией — пропущена",
                    "muted",
                )
                continue
            self._status(f"Роли: {index}/{total} — {name}")
            payload: Dict[str, Any] = {
                "name": name,
                "permissions": str(role.get("permissions", "0")),
                "color": safe_int(role.get("color"), 0),
                "hoist": bool(role.get("hoist")),
                "mentionable": bool(role.get("mentionable")),
            }
            if role.get("unicode_emoji"):
                payload["unicode_emoji"] = str(role["unicode_emoji"])
            icon_hash = role.get("icon")
            if (
                isinstance(icon_hash, str)
                and icon_hash
                and not payload.get("unicode_emoji")
            ):
                icon_url = (
                    f"{self.cdn_base}/role-icons/"
                    f"{role.get('id', '')}/{icon_hash}.png"
                )
                icon_data, icon_err = await self._download(session, icon_url)
                if icon_data:
                    payload["icon"] = make_data_uri(icon_data, "image/png")
                else:
                    self._log(
                        f"Роль «{name}»: не удалось скачать иконку — {icon_err}",
                        "muted",
                    )
            st, data, err = await self._api(
                session,
                "POST",
                f"/guilds/{self.target_id}/roles",
                json_body=payload,
            )
            if err and "icon" in payload and st in (400, 403):
                self._log(
                    f"Роль «{name}»: не удалось создать с иконкой, "
                    "пробую без неё",
                    "muted",
                )
                retry_payload = dict(payload)
                retry_payload.pop("icon", None)
                st, data, err = await self._api(
                    session,
                    "POST",
                    f"/guilds/{self.target_id}/roles",
                    json_body=retry_payload,
                )
            if err or not isinstance(data, dict) or not data.get("id"):
                self._warn(f"Роль «{name}»: {err or 'некорректный ответ'}")
                continue
            new_id = str(data["id"])
            self.role_map[str(role.get("id", ""))] = new_id
            created.append((safe_int(role.get("position"), 0), new_id))
            self.stats["roles"] += 1
            self._log(f"Роль «{name}» создана", "ok")

        if created:
            self._check_stop()
            ordered = sorted(created, key=lambda item: item[0])
            # Позиции 1..N: новые роли остаются ниже роли бота (иначе Discord
            # может отклонить перемещение выше его наивысшей роли), а порядок
            # между перенесёнными ролями сохраняется.
            positions = [
                {"id": new_id, "position": index}
                for index, (_, new_id) in enumerate(ordered, 1)
            ]
            st, _, err = await self._api(
                session,
                "PATCH",
                f"/guilds/{self.target_id}/roles",
                json_body=positions,
            )
            if err:
                self._log(f"Не удалось изменить порядок ролей: {err}", "warn")
            else:
                self._log("Порядок ролей обновлён", "muted")

    def _map_overwrites(self, overwrites: Any) -> List[Dict[str, Any]]:
        mapped: List[Dict[str, Any]] = []
        if not isinstance(overwrites, list):
            return mapped
        for overwrite in overwrites:
            if not isinstance(overwrite, dict):
                continue
            otype = safe_int(overwrite.get("type"), 0)
            oid = str(overwrite.get("id", ""))
            if not oid:
                continue
            if otype == 0:
                if oid == self.source_id:
                    new_id = self.target_id
                else:
                    new_id = self.role_map.get(oid)
                if not new_id:
                    continue
            elif otype == 1:
                # ID пользователя одинаков во всех серверах.
                new_id = oid
            else:
                continue
            mapped.append(
                {
                    "id": new_id,
                    "type": otype,
                    "allow": str(overwrite.get("allow", "0")),
                    "deny": str(overwrite.get("deny", "0")),
                }
            )
        return mapped

    def _build_channel_payload(
        self,
        channel: Dict[str, Any],
        parent_new: Optional[str],
        options: Dict[str, bool],
    ) -> Dict[str, Any]:
        ctype = safe_int(channel.get("type"), 0)
        payload: Dict[str, Any] = {
            "name": str(channel.get("name") or "channel"),
            "type": ctype,
        }
        if parent_new:
            payload["parent_id"] = parent_new
        if options.get("overwrites"):
            mapped = self._map_overwrites(channel.get("permission_overwrites"))
            if mapped:
                payload["permission_overwrites"] = mapped

        if ctype in (0, 5):
            topic = channel.get("topic")
            if isinstance(topic, str) and topic:
                payload["topic"] = topic
            if "nsfw" in channel:
                payload["nsfw"] = bool(channel.get("nsfw"))
            rate_limit = channel.get("rate_limit_per_user")
            if isinstance(rate_limit, int) and rate_limit > 0:
                payload["rate_limit_per_user"] = rate_limit
            auto_archive = channel.get("default_auto_archive_duration")
            if auto_archive in (60, 1440, 4320, 10080):
                payload["default_auto_archive_duration"] = int(auto_archive)
            if ctype == 0:
                thread_rate = channel.get("default_thread_rate_limit_per_user")
                if isinstance(thread_rate, int) and thread_rate > 0:
                    payload["default_thread_rate_limit_per_user"] = thread_rate
        elif ctype in (2, 13):
            bitrate = channel.get("bitrate")
            if isinstance(bitrate, int) and bitrate > 0:
                payload["bitrate"] = bitrate
            user_limit = channel.get("user_limit")
            if isinstance(user_limit, int) and user_limit >= 0:
                payload["user_limit"] = user_limit
            rtc_region = channel.get("rtc_region")
            if isinstance(rtc_region, str) and rtc_region:
                payload["rtc_region"] = rtc_region
            quality = channel.get("video_quality_mode")
            if isinstance(quality, int):
                payload["video_quality_mode"] = quality
        elif ctype in (15, 16):
            topic = channel.get("topic")
            if isinstance(topic, str) and topic:
                payload["topic"] = topic
            if "nsfw" in channel and ctype == 15:
                payload["nsfw"] = bool(channel.get("nsfw"))
            rate_limit = channel.get("rate_limit_per_user")
            if isinstance(rate_limit, int) and rate_limit > 0:
                payload["rate_limit_per_user"] = rate_limit
            auto_archive = channel.get("default_auto_archive_duration")
            if auto_archive in (60, 1440, 4320, 10080):
                payload["default_auto_archive_duration"] = int(auto_archive)
            thread_rate = channel.get("default_thread_rate_limit_per_user")
            if isinstance(thread_rate, int) and thread_rate > 0:
                payload["default_thread_rate_limit_per_user"] = thread_rate
            sort_order = channel.get("default_sort_order")
            if isinstance(sort_order, int):
                payload["default_sort_order"] = sort_order
            if ctype == 15:
                layout = channel.get("default_forum_layout")
                if isinstance(layout, int):
                    payload["default_forum_layout"] = layout
            reaction = channel.get("default_reaction_emoji")
            if isinstance(reaction, dict):
                emoji_name = reaction.get("emoji_name")
                if isinstance(emoji_name, str) and emoji_name:
                    payload["default_reaction_emoji"] = {
                        "emoji_name": emoji_name
                    }
            tags = []
            for tag in channel.get("available_tags") or []:
                if not isinstance(tag, dict):
                    continue
                tag_name = str(tag.get("name") or "").strip()
                if not tag_name:
                    continue
                entry: Dict[str, Any] = {
                    "name": tag_name[:20],
                    "moderated": bool(tag.get("moderated")),
                }
                emoji_name = tag.get("emoji_name")
                if isinstance(emoji_name, str) and emoji_name:
                    entry["emoji_name"] = emoji_name
                tags.append(entry)
            if tags:
                payload["available_tags"] = tags
        return payload

    def _channel_variants(self, payload: Dict[str, Any]) -> List[Dict[str, Any]]:
        variants: List[Dict[str, Any]] = [payload]
        ows = payload.get("permission_overwrites")
        if isinstance(ows, list) and any(
            isinstance(o, dict) and safe_int(o.get("type"), 0) == 1 for o in ows
        ):
            without_members = dict(payload)
            without_members["permission_overwrites"] = [
                o
                for o in ows
                if not (isinstance(o, dict) and safe_int(o.get("type"), 0) == 1)
            ]
            variants.append(without_members)
        current = variants[-1]
        current_ows = current.get("permission_overwrites")
        core: Dict[str, Any] = {
            "name": payload["name"],
            "type": payload["type"],
        }
        if "parent_id" in payload:
            core["parent_id"] = payload["parent_id"]
        # Если в полном запросе есть дополнительные поля (topic, bitrate и т.п.),
        # пробуем сначала без них, но с правами доступа, затем — минимальный набор.
        extra_keys = set(current) - {"name", "type", "parent_id"} - (
            {"permission_overwrites"} if current_ows else set()
        )
        if extra_keys:
            slim = dict(core)
            if current_ows:
                slim["permission_overwrites"] = current_ows
            variants.append(slim)
        if current_ows:
            variants.append(dict(core))
        result: List[Dict[str, Any]] = []
        seen = set()
        for variant in variants:
            key = json.dumps(variant, sort_keys=True, ensure_ascii=False)
            if key in seen:
                continue
            seen.add(key)
            result.append(variant)
        return result

    async def _create_channel_with_fallback(
        self,
        session: aiohttp.ClientSession,
        payload: Dict[str, Any],
        label: str,
    ) -> Tuple[Optional[Dict[str, Any]], Optional[Dict[str, Any]], Optional[str]]:
        variants = self._channel_variants(payload)
        last_error: Optional[str] = None
        for index, variant in enumerate(variants):
            self._check_stop()
            if index > 0:
                self._log(f"{label}: пробую упрощённый запрос...", "muted")
            st, data, err = await self._api(
                session,
                "POST",
                f"/guilds/{self.target_id}/channels",
                json_body=variant,
            )
            last_error = err
            if err is None and isinstance(data, dict) and data.get("id"):
                return data, variant, None
            if err is None:
                last_error = "некорректный ответ"
            if st not in (400, 403):
                break
        return None, None, last_error or "не удалось создать канал"

    async def _clone_channels(
        self,
        session: aiohttp.ClientSession,
        source_channels: List[Dict[str, Any]],
        options: Dict[str, bool],
    ) -> None:
        self._status("Перенос категорий и каналов...")
        if options.get("overwrites") and not options.get("roles"):
            self._log(
                "Права доступа других ролей не переносятся: перенос ролей выключен",
                "muted",
            )
        categories = [
            c for c in source_channels if safe_int(c.get("type"), -1) == 4
        ]
        categories.sort(
            key=lambda c: (
                safe_int(c.get("position"), 0),
                str(c.get("id", "")),
            )
        )
        others = [
            c for c in source_channels if safe_int(c.get("type"), -1) != 4
        ]
        category_order = {
            str(c.get("id", "")): index for index, c in enumerate(categories)
        }

        def channel_key(channel: Dict[str, Any]) -> Tuple[int, int, str]:
            parent = str(channel.get("parent_id") or "")
            return (
                category_order.get(parent, -1),
                safe_int(channel.get("position"), 0),
                str(channel.get("id", "")),
            )

        others.sort(key=channel_key)
        created_order: List[Tuple[Dict[str, Any], str]] = []
        total = len(categories) + len(others)
        done = 0

        for channel in categories:
            self._check_stop()
            done += 1
            name = str(channel.get("name") or "category")
            self._status(f"Каналы: {done}/{total} — категория «{name}»")
            payload = self._build_channel_payload(channel, None, options)
            data, used, err = await self._create_channel_with_fallback(
                session, payload, f"Категория «{name}»"
            )
            if err or not isinstance(data, dict):
                self._warn(f"Категория «{name}»: {err or 'некорректный ответ'}")
                continue
            source_cid = str(channel.get("id", ""))
            new_id = str(data["id"])
            if source_cid:
                self.channel_map[source_cid] = new_id
            created_order.append((channel, new_id))
            self.stats["categories"] += 1
            if used and isinstance(used.get("permission_overwrites"), list):
                self.stats["overwrites"] += len(used["permission_overwrites"])
            self._log(f"Категория «{name}» создана", "ok")

        for channel in others:
            self._check_stop()
            done += 1
            name = str(channel.get("name") or "channel")
            ctype = safe_int(channel.get("type"), -1)
            if ctype not in SUPPORTED_CHANNEL_TYPES:
                self.stats["skipped"] += 1
                self._log(
                    f"Канал «{name}»: тип {ctype} не поддерживается — пропущен",
                    "muted",
                )
                continue
            self._status(f"Каналы: {done}/{total} — «{name}»")
            source_parent = str(channel.get("parent_id") or "")
            parent_new = (
                self.channel_map.get(source_parent) if source_parent else None
            )
            payload = self._build_channel_payload(channel, parent_new, options)
            data, used, err = await self._create_channel_with_fallback(
                session, payload, f"Канал «{name}»"
            )
            if err or not isinstance(data, dict):
                self._warn(f"Канал «{name}»: {err or 'некорректный ответ'}")
                continue
            source_cid = str(channel.get("id", ""))
            new_id = str(data["id"])
            if source_cid:
                self.channel_map[source_cid] = new_id
            created_order.append((channel, new_id))
            self.stats["channels"] += 1
            if used and isinstance(used.get("permission_overwrites"), list):
                self.stats["overwrites"] += len(used["permission_overwrites"])
            self._log(f"Канал «{name}» создан", "ok")

        if created_order:
            await self._reorder_channels(session, created_order)

    async def _reorder_channels(
        self,
        session: aiohttp.ClientSession,
        created_order: List[Tuple[Dict[str, Any], str]],
    ) -> None:
        self._check_stop()
        positions: List[Dict[str, Any]] = []
        for channel, new_id in created_order:
            entry: Dict[str, Any] = {"id": new_id}
            position = channel.get("position")
            if isinstance(position, int):
                entry["position"] = position
            source_parent = str(channel.get("parent_id") or "")
            if source_parent and source_parent in self.channel_map:
                entry["parent_id"] = self.channel_map[source_parent]
            positions.append(entry)
        st, _, err = await self._api(
            session,
            "PATCH",
            f"/guilds/{self.target_id}/channels",
            json_body=positions,
        )
        if err:
            self._log(f"Не удалось упорядочить каналы: {err}", "muted")
        else:
            self._log("Порядок каналов обновлён", "muted")

    async def _clone_emojis(
        self,
        session: aiohttp.ClientSession,
        source_emojis: List[Dict[str, Any]],
    ) -> None:
        if not source_emojis:
            self._log("Эмодзи на исходном сервере не найдены", "muted")
            return
        self._status("Перенос эмодзи...")
        total = len(source_emojis)
        for index, emoji in enumerate(source_emojis, 1):
            self._check_stop()
            name = str(emoji.get("name") or "emoji").strip() or "emoji"
            emoji_id = str(emoji.get("id") or "")
            if not emoji_id:
                continue
            animated = bool(emoji.get("animated"))
            self._status(f"Эмодзи: {index}/{total} — :{name}:")
            payload_roles: Optional[List[str]] = None
            source_roles = emoji.get("roles")
            if isinstance(source_roles, list) and source_roles:
                mapped = [
                    self.role_map[str(rid)]
                    for rid in source_roles
                    if str(rid) in self.role_map
                ]
                if not mapped:
                    self.stats["skipped"] += 1
                    self._log(
                        f"Эмодзи :{name}: ограничено ролями, которые не "
                        "перенесены — пропущено",
                        "muted",
                    )
                    continue
                payload_roles = mapped
            ext = "gif" if animated else "png"
            url = f"{self.cdn_base}/emojis/{emoji_id}.{ext}"
            data, dl_err = await self._download(session, url)
            if not data:
                self._warn(
                    f"Эмодзи :{name}: не удалось скачать изображение — {dl_err}"
                )
                continue
            payload: Dict[str, Any] = {
                "name": name,
                "image": make_data_uri(
                    data, "image/gif" if animated else "image/png"
                ),
            }
            if payload_roles:
                payload["roles"] = payload_roles
            st, _, err = await self._api(
                session,
                "POST",
                f"/guilds/{self.target_id}/emojis",
                json_body=payload,
            )
            if err:
                self._warn(f"Эмодзи :{name}: {err}")
                continue
            self.stats["emojis"] += 1
            self._log(f"Эмодзи :{name}: скопировано", "ok")


class DiscordClonerApp:
    def __init__(self) -> None:
        ctk.set_appearance_mode("dark")
        ctk.set_default_color_theme("blue")

        self.root = ctk.CTk(fg_color=BG)
        self.root.title("Discord Server Cloner")
        self.root.minsize(700, 760)
        self.root.protocol("WM_DELETE_WINDOW", self._on_close)

        self.events: "queue.Queue[tuple]" = queue.Queue()
        self.stop_event = threading.Event()
        self.running = False
        self.loading = False
        self._alive = True
        self.guild_labels: Dict[str, str] = {}
        self.guilds_by_id: Dict[str, Dict[str, Any]] = {}

        self._build_ui()
        self._build_menu()
        self._center_window(780, 920)
        self.root.after(100, self._pump_events)

    def _center_window(self, width: int, height: int) -> None:
        self.root.update_idletasks()
        screen_w = self.root.winfo_screenwidth()
        screen_h = self.root.winfo_screenheight()
        width = max(600, min(width, screen_w - 40))
        height = max(640, min(height, screen_h - 90))
        x = max(0, (screen_w - width) // 2)
        y = max(0, (screen_h - height) // 2)
        self.root.geometry(f"{width}x{height}+{x}+{y}")

    def _card(self, parent, number: str, title: str):
        card = ctk.CTkFrame(
            parent,
            fg_color=CARD,
            border_color=BORDER,
            border_width=1,
            corner_radius=14,
        )
        card.pack(fill="x", pady=(6, 0))
        head = ctk.CTkFrame(card, fg_color="transparent")
        head.pack(fill="x", padx=16, pady=(9, 0))
        ctk.CTkLabel(
            head,
            text=number,
            width=32,
            height=22,
            corner_radius=6,
            fg_color=ACCENT_BG,
            text_color=ACCENT,
            font=("Segoe UI", 11, "bold"),
        ).pack(side="left")
        ctk.CTkLabel(
            head,
            text=title,
            text_color="#e8eefb",
            font=("Segoe UI", 14, "bold"),
        ).pack(side="left", padx=(10, 0))
        return card

    def _make_switch(self, parent, text: str, variable: tk.IntVar, danger: bool = False):
        return ctk.CTkSwitch(
            parent,
            text=text,
            variable=variable,
            onvalue=1,
            offvalue=0,
            progress_color=RED if danger else BLUE,
            fg_color="#1e2d47",
            button_color="#f8fafc",
            button_hover_color="#e2e8f0",
            text_color="#fca5a5" if danger else "#e5edf9",
            font=("Segoe UI", 12),
        )

    def _build_menu(self) -> None:
        menu_kwargs = dict(
            tearoff=0,
            bg=CARD,
            fg=TEXT,
            activebackground=BLUE,
            activeforeground="#ffffff",
            activeborderwidth=0,
        )
        menubar = tk.Menu(
            self.root,
            bg=BG,
            fg=TEXT,
            activebackground=BLUE,
            activeforeground="#ffffff",
            borderwidth=0,
        )
        file_menu = tk.Menu(menubar, **menu_kwargs)
        file_menu.add_command(
            label="Выход", command=self._on_close
        )
        menubar.add_cascade(label="Файл", menu=file_menu)

        actions_menu = tk.Menu(menubar, **menu_kwargs)
        actions_menu.add_command(
            label="Подключиться и загрузить серверы",
            command=self._on_connect,
        )
        actions_menu.add_command(
            label="Начать клонирование", command=self._on_start
        )
        actions_menu.add_command(label="Остановить", command=self._on_stop)
        menubar.add_cascade(label="Действия", menu=actions_menu)

        help_menu = tk.Menu(menubar, **menu_kwargs)
        help_menu.add_command(
            label="Что переносится", command=self._show_transfer_info
        )
        help_menu.add_command(
            label="О программе", command=self._show_about
        )
        menubar.add_cascade(label="Справка", menu=help_menu)
        self.root.configure(menu=menubar)

    def _build_ui(self) -> None:
        main = ctk.CTkFrame(self.root, fg_color="transparent")
        main.pack(fill="both", expand=True, padx=18, pady=10)

        # Шапка
        hero = ctk.CTkFrame(
            main,
            fg_color="#0e1a2f",
            border_color="#1e3557",
            border_width=1,
            corner_radius=16,
        )
        hero.pack(fill="x")
        hero_inner = ctk.CTkFrame(hero, fg_color="transparent")
        hero_inner.pack(fill="x", padx=16, pady=10)
        ctk.CTkLabel(
            hero_inner,
            text="⧉",
            width=46,
            height=46,
            corner_radius=12,
            fg_color=BLUE,
            text_color="#ffffff",
            font=("Segoe UI Symbol", 22, "bold"),
        ).pack(side="left")
        titles = ctk.CTkFrame(hero_inner, fg_color="transparent")
        titles.pack(side="left", padx=(12, 0))
        ctk.CTkLabel(
            titles,
            text="Discord Server Cloner",
            text_color="#ffffff",
            font=("Segoe UI", 21, "bold"),
            anchor="w",
        ).pack(anchor="w")
        ctk.CTkLabel(
            titles,
            text="Перенос сервера: роли, каналы, права и оформление",
            text_color="#94accb",
            font=("Segoe UI", 12),
            anchor="w",
        ).pack(anchor="w", pady=(1, 0))
        ctk.CTkButton(
            hero_inner,
            text="Что переносится?",
            width=150,
            height=34,
            corner_radius=9,
            fg_color="#142136",
            hover_color="#1c2f4c",
            border_width=1,
            border_color="#29456f",
            text_color="#dbeafe",
            font=("Segoe UI", 11),
            command=self._show_transfer_info,
        ).pack(side="right")

        # 01. Токен
        card1 = self._card(main, "01", "Токен и подключение")
        row1 = ctk.CTkFrame(card1, fg_color="transparent")
        row1.pack(fill="x", padx=16, pady=(8, 4))
        self.token_entry = ctk.CTkEntry(
            row1,
            height=42,
            corner_radius=9,
            fg_color=INPUT_BG,
            border_width=1,
            border_color="#16233a",
            text_color=TEXT,
            placeholder_text="Вставьте токен Discord (аккаунта или бота)...",
            placeholder_text_color=PLACEHOLDER,
            show="•",
            font=("Segoe UI", 13),
        )
        self.token_entry.pack(side="left", fill="x", expand=True)
        self.token_shown = False
        self.toggle_token_button = ctk.CTkButton(
            row1,
            text="Показать",
            width=86,
            height=42,
            corner_radius=9,
            fg_color="#142136",
            hover_color="#1c2f4c",
            border_width=1,
            border_color=BORDER,
            text_color=TEXT,
            font=("Segoe UI", 12),
            command=self._toggle_token,
        )
        self.toggle_token_button.pack(side="left", padx=(8, 0))
        self.connect_button = ctk.CTkButton(
            row1,
            text="Подключиться",
            width=148,
            height=42,
            corner_radius=9,
            fg_color=BLUE,
            hover_color=BLUE_HOVER,
            text_color="#ffffff",
            font=("Segoe UI", 13, "bold"),
            command=self._on_connect,
        )
        self.connect_button.pack(side="left", padx=(8, 0))
        ctk.CTkLabel(
            card1,
            text=(
                "Токен используется только в памяти и не сохраняется на диск. "
                "На целевом сервере нужны права администратора."
            ),
            text_color=MUTED,
            font=("Segoe UI", 11),
            justify="left",
            anchor="w",
        ).pack(fill="x", padx=16, pady=(0, 10))

        # 02. Серверы
        card2 = self._card(main, "02", "Серверы")
        cols = ctk.CTkFrame(card2, fg_color="transparent")
        cols.pack(fill="x", padx=16, pady=(8, 2))
        cols.grid_columnconfigure(0, weight=1, uniform="srv")
        cols.grid_columnconfigure(1, weight=1, uniform="srv")

        ctk.CTkLabel(
            cols,
            text="Исходный сервер (откуда копируем)",
            text_color=MUTED,
            font=("Segoe UI", 11),
            anchor="w",
        ).grid(row=0, column=0, sticky="w", padx=(0, 8))
        ctk.CTkLabel(
            cols,
            text="Целевой сервер (куда переносим)",
            text_color=MUTED,
            font=("Segoe UI", 11),
            anchor="w",
        ).grid(row=0, column=1, sticky="w", padx=(8, 0))

        self.source_var = tk.StringVar(value=PLACEHOLDER_GUILD)
        self.target_var = tk.StringVar(value=PLACEHOLDER_GUILD)
        combo_style = dict(
            height=40,
            corner_radius=9,
            fg_color=INPUT_BG,
            border_width=1,
            border_color="#16233a",
            button_color="#16233a",
            button_hover_color="#243754",
            dropdown_fg_color=CARD,
            dropdown_hover_color="#16233a",
            dropdown_text_color=TEXT,
            text_color=TEXT,
            font=("Segoe UI", 13),
            dropdown_font=("Segoe UI", 12),
        )
        self.source_combo = ctk.CTkComboBox(
            cols,
            variable=self.source_var,
            values=[PLACEHOLDER_GUILD],
            **combo_style,
        )
        self.source_combo.grid(row=1, column=0, sticky="ew", padx=(0, 8), pady=(4, 0))
        self.target_combo = ctk.CTkComboBox(
            cols,
            variable=self.target_var,
            values=[PLACEHOLDER_GUILD],
            **combo_style,
        )
        self.target_combo.grid(row=1, column=1, sticky="ew", padx=(8, 0), pady=(4, 0))
        ctk.CTkLabel(
            card2,
            text=(
                "Выберите сервер из списка после подключения или вставьте "
                "ID / ссылку на сервер вручную."
            ),
            text_color=MUTED,
            font=("Segoe UI", 11),
            justify="left",
            anchor="w",
        ).pack(fill="x", padx=16, pady=(4, 10))

        # 03. Что переносить
        card3 = self._card(main, "03", "Что переносить")
        opts = ctk.CTkFrame(card3, fg_color="transparent")
        opts.pack(fill="x", padx=16, pady=(8, 10))
        opts.grid_columnconfigure(0, weight=1, uniform="opt")
        opts.grid_columnconfigure(1, weight=1, uniform="opt")

        self.opt_guild = tk.IntVar(value=1)
        self.opt_roles = tk.IntVar(value=1)
        self.opt_channels = tk.IntVar(value=1)
        self.opt_overwrites = tk.IntVar(value=1)
        self.opt_emojis = tk.IntVar(value=1)
        self.opt_cleanup = tk.IntVar(value=0)

        self._make_switch(
            opts, "Название и иконка сервера", self.opt_guild
        ).grid(row=0, column=0, sticky="w", pady=4)
        self._make_switch(
            opts, "Роли и их права", self.opt_roles
        ).grid(row=1, column=0, sticky="w", pady=4)
        self._make_switch(
            opts, "Категории и каналы", self.opt_channels
        ).grid(row=2, column=0, sticky="w", pady=4)
        self._make_switch(
            opts, "Эмодзи", self.opt_emojis
        ).grid(row=3, column=0, sticky="w", pady=4)
        self._make_switch(
            opts, "Права доступа (overwrites)", self.opt_overwrites
        ).grid(row=0, column=1, sticky="w", pady=4, padx=(12, 0))
        self._make_switch(
            opts, "Очистить цель (удалить каналы и роли)", self.opt_cleanup, danger=True
        ).grid(row=1, column=1, sticky="w", pady=4, padx=(12, 0))

        # Кнопки
        buttons = ctk.CTkFrame(main, fg_color="transparent")
        buttons.pack(fill="x", pady=(10, 0))
        buttons.grid_columnconfigure(0, weight=1)
        buttons.grid_columnconfigure(1, weight=1)
        self.start_button = ctk.CTkButton(
            buttons,
            text="▶  Начать клонирование",
            height=44,
            corner_radius=10,
            fg_color=BLUE,
            hover_color=BLUE_HOVER,
            text_color="#ffffff",
            font=("Segoe UI", 15, "bold"),
            command=self._on_start,
        )
        self.start_button.grid(row=0, column=0, sticky="ew", padx=(0, 5))
        self.stop_button = ctk.CTkButton(
            buttons,
            text="■  Остановить",
            height=44,
            corner_radius=10,
            fg_color=RED,
            hover_color=RED_HOVER,
            border_width=1,
            border_color="#ef4444",
            text_color="#ffffff",
            font=("Segoe UI", 15, "bold"),
            state="disabled",
            command=self._on_stop,
        )
        self.stop_button.grid(row=0, column=1, sticky="ew", padx=(5, 0))

        # Статус
        self.status_label = ctk.CTkLabel(
            main,
            text="●  Готов к запуску",
            text_color=MUTED,
            font=("Segoe UI", 12),
            anchor="w",
        )
        self.status_label.pack(fill="x", pady=(8, 0))

        # Лог
        log_card = ctk.CTkFrame(
            main,
            fg_color=CARD,
            border_color=BORDER,
            border_width=1,
            corner_radius=14,
        )
        log_card.pack(fill="both", expand=True, pady=(6, 0))
        log_head = ctk.CTkFrame(log_card, fg_color="transparent")
        log_head.pack(fill="x", padx=16, pady=(8, 0))
        ctk.CTkLabel(
            log_head,
            text="Лог",
            text_color="#e8eefb",
            font=("Segoe UI", 13, "bold"),
        ).pack(side="left")
        ctk.CTkButton(
            log_head,
            text="Очистить",
            width=78,
            height=24,
            corner_radius=7,
            fg_color="transparent",
            hover_color="#15233a",
            border_width=1,
            border_color=BORDER,
            text_color=MUTED,
            font=("Segoe UI", 11),
            command=self._clear_log,
        ).pack(side="right")
        self.log_box = ctk.CTkTextbox(
            log_card,
            height=120,
            fg_color=LOG_BG,
            border_width=1,
            border_color="#131f33",
            corner_radius=10,
            text_color=MUTED,
            font=("Consolas", 12),
            wrap="word",
            border_spacing=10,
            scrollbar_button_color="#1e2a3f",
            scrollbar_button_hover_color="#2b3b57",
        )
        self.log_box.pack(fill="both", expand=True, padx=12, pady=(6, 10))
        self.log_box.configure(state="disabled")
        inner_log = self.log_box._textbox
        for tag, color in (
            ("ok", OK_COLOR),
            ("err", ERR_COLOR),
            ("warn", WARN_COLOR),
            ("info", INFO_COLOR),
            ("muted", MUTED),
        ):
            inner_log.tag_config(tag, foreground=color)

    def _toggle_token(self) -> None:
        self.token_shown = not self.token_shown
        self.token_entry.configure(show="" if self.token_shown else "•")
        self.toggle_token_button.configure(
            text="Скрыть" if self.token_shown else "Показать"
        )

    def _show_transfer_info(self) -> None:
        messagebox.showinfo(
            "Что переносится",
            "Переносится:\n"
            "• название и иконка сервера;\n"
            "• роли: названия, цвета, права, hoist, mentionable, "
            "иконки/эмодзи и порядок;\n"
            "• права роли @everyone;\n"
            "• категории и каналы: текстовые, голосовые, новостные, "
            "сценические, форумные и медиаканалы (темы, слоумоу, "
            "теги, лимиты);\n"
            "• права доступа (overwrites) для ролей, @everyone и участников;\n"
            "• эмодзи (обычные и анимированные, с ограничениями по ролям).\n\n"
            "Не переносится:\n"
            "• сообщения, история чатов, ветки и посты форумов;\n"
            "• участники сервера, баны, приглашения;\n"
            "• вебхуки, интеграции, боты и их роли;\n"
            "• стикеры, звуковая панель и настройки сервера "
            "(уровень проверки и т.п.);\n"
            "• ID сервера и его владелец.",
        )

    def _show_about(self) -> None:
        messagebox.showinfo(
            "О программе",
            "Discord Server Cloner\n\n"
            "Переносит структуру одного Discord-сервера на другой через "
            "Discord API. Токен хранится только в памяти и не сохраняется "
            "на диск.",
        )

    # ---------- Лог и статус ----------
    def _append_log(self, text: str, tag: str = "muted") -> None:
        if not self._alive:
            return
        self.log_box.configure(state="normal")
        self.log_box.insert("end", text + "\n", tag)
        self.log_box._textbox.see("end")
        self.log_box.configure(state="disabled")

    def _clear_log(self) -> None:
        if not self._alive:
            return
        self.log_box.configure(state="normal")
        self.log_box.delete("1.0", "end")
        self.log_box.configure(state="disabled")

    def _thread_log(self, text: str, tag: str = "muted") -> None:
        self.events.put(
            ("log", f"[{time.strftime('%H:%M:%S')}] {text}", tag)
        )

    def _set_status(self, text: str, color: str = MUTED) -> None:
        if self._alive:
            self.status_label.configure(text=f"●  {text}", text_color=color)

    def _pump_events(self) -> None:
        if not self._alive:
            return
        try:
            while True:
                event = self.events.get_nowait()
                kind = event[0]
                if kind == "log":
                    _, text, tag = event
                    self._append_log(text, tag)
                elif kind == "status":
                    _, text, color = event
                    self._set_status(text, color)
                elif kind == "guilds":
                    _, guilds, user, error = event
                    self._on_guilds_loaded(guilds, user, error)
                elif kind == "done":
                    _, ok, message, stopped = event
                    self._finish(ok, message, stopped)
        except queue.Empty:
            pass
        self.root.after(100, self._pump_events)

    def _finish(self, ok: bool, message: str, stopped: bool) -> None:
        self.running = False
        self.stop_event.clear()
        self.start_button.configure(state="normal")
        self.stop_button.configure(state="disabled")
        if not self.loading:
            self.connect_button.configure(state="normal")
        stamp = f"[{time.strftime('%H:%M:%S')}] "
        if not ok:
            self._append_log(stamp + message, "err")
            self._set_status("Ошибка — подробности в логе", ERR_COLOR)
        elif stopped:
            self._append_log(stamp + message, "warn")
            self._set_status("Остановлено пользователем", WARN_COLOR)
        else:
            self._append_log(stamp + message, "ok")
            self._set_status("Готово — клонирование завершено", OK_COLOR)

    # ---------- Подключение и список серверов ----------
    def _on_connect(self) -> None:
        if self.loading or self.running:
            return
        token = self.token_entry.get().strip()
        if not token:
            messagebox.showwarning("Токен", "Вставьте токен Discord.")
            return
        self.loading = True
        self.stop_event.clear()
        self.connect_button.configure(state="disabled", text="Подключение...")
        self._set_status("Подключение к Discord...", INFO_COLOR)
        self._thread_log("Подключение к Discord...", "info")
        threading.Thread(
            target=self._connect_worker, args=(token,), daemon=True
        ).start()

    def _connect_worker(self, token: str) -> None:
        async def run() -> None:
            try:
                timeout = aiohttp.ClientTimeout(total=30, sock_connect=15)
                async with aiohttp.ClientSession(timeout=timeout) as session:
                    headers, user, guilds, error = await connect_account(
                        session, token, self.stop_event
                    )
                    self.events.put(("guilds", guilds, user, error))
            except Exception as exc:  # noqa: BLE001
                self.events.put(
                    ("guilds", None, None, f"{type(exc).__name__}: {exc}")
                )

        asyncio.run(run())

    def _on_guilds_loaded(
        self,
        guilds: Optional[List[Dict[str, Any]]],
        user: Optional[Dict[str, Any]],
        error: Optional[str],
    ) -> None:
        self.loading = False
        self.connect_button.configure(state="normal", text="Подключиться")
        if error:
            if error == "остановлено":
                return
            self._thread_log(f"Ошибка подключения: {error}", "err")
            self._set_status("Ошибка подключения — подробности в логе", ERR_COLOR)
            return

        guilds = guilds or []
        self.guild_labels = {}
        self.guilds_by_id = {}
        items: List[Tuple[str, str]] = []
        for guild in guilds:
            if not isinstance(guild, dict):
                continue
            gid = str(guild.get("id") or "")
            if not gid:
                continue
            name = str(guild.get("name") or gid)
            self.guilds_by_id[gid] = guild
            items.append((name, gid))
        items.sort(key=lambda item: (item[0].lower(), item[1]))
        labels: List[str] = []
        for name, gid in items:
            label = f"{name}  ·  {gid}"
            self.guild_labels[label] = gid
            labels.append(label)
        values = [PLACEHOLDER_GUILD] + labels
        self.source_combo.configure(values=values)
        self.target_combo.configure(values=values)
        for variable in (self.source_var, self.target_var):
            if variable.get() not in values:
                variable.set(PLACEHOLDER_GUILD)

        username = str((user or {}).get("username") or "?")
        self._thread_log(
            f"Подключено: @{username} · доступно серверов: {len(items)}",
            "ok",
        )
        if items:
            self._set_status(f"Серверы загружены: {len(items)}", OK_COLOR)
            self._thread_log(
                "Выберите исходный и целевой сервер в списках.", "muted"
            )
        else:
            self._thread_log(
                "Серверы не найдены — вставьте ID сервера вручную.", "warn"
            )
            self._set_status("Серверы не найдены", WARN_COLOR)

    def _guild_name(self, guild_id: str) -> Optional[str]:
        guild = self.guilds_by_id.get(str(guild_id))
        if isinstance(guild, dict) and guild.get("name"):
            return str(guild["name"])
        return None

    # ---------- Клонирование ----------
    def _format_stats(self, stats: Dict[str, int], stopped: bool = False) -> str:
        parts = [
            f"роли: {stats.get('roles', 0)}",
            f"категории: {stats.get('categories', 0)}",
            f"каналы: {stats.get('channels', 0)}",
            f"эмодзи: {stats.get('emojis', 0)}",
            f"права доступа: {stats.get('overwrites', 0)}",
        ]
        if stats.get("deleted_channels") or stats.get("deleted_roles"):
            parts.append(
                f"удалено — каналов: {stats.get('deleted_channels', 0)}, "
                f"ролей: {stats.get('deleted_roles', 0)}"
            )
        prefix = "Остановлено. " if stopped else "Готово. "
        suffix = ""
        if stats.get("errors"):
            suffix += f" Ошибок/предупреждений: {stats['errors']}."
        if stats.get("skipped"):
            suffix += f" Пропущено: {stats['skipped']}."
        return prefix + "Создано — " + ", ".join(parts) + "." + suffix

    def _on_start(self) -> None:
        if self.running:
            return
        if self.loading:
            messagebox.showinfo("Подождите", "Идёт подключение к Discord.")
            return
        token = self.token_entry.get().strip()
        if not token:
            messagebox.showwarning("Токен", "Вставьте токен Discord.")
            return
        source_id = parse_guild_id(self.source_var.get(), self.guild_labels)
        target_id = parse_guild_id(self.target_var.get(), self.guild_labels)
        if not source_id:
            messagebox.showwarning(
                "Серверы",
                "Выберите исходный сервер или вставьте его ID/ссылку.",
            )
            return
        if not target_id:
            messagebox.showwarning(
                "Серверы",
                "Выберите целевой сервер или вставьте его ID/ссылку.",
            )
            return
        if source_id == target_id:
            messagebox.showerror(
                "Серверы",
                "Исходный и целевой сервер совпадают. Выберите разные серверы.",
            )
            return
        options = {
            "guild": bool(self.opt_guild.get()),
            "roles": bool(self.opt_roles.get()),
            "channels": bool(self.opt_channels.get()),
            "overwrites": bool(self.opt_overwrites.get()),
            "emojis": bool(self.opt_emojis.get()),
            "cleanup": bool(self.opt_cleanup.get()),
        }
        if not any(
            options[key]
            for key in ("guild", "roles", "channels", "emojis", "cleanup")
        ):
            messagebox.showwarning(
                "Параметры", "Выберите хотя бы один пункт для переноса."
            )
            return
        if options["cleanup"]:
            confirmed = messagebox.askyesno(
                "Очистка целевого сервера",
                "На целевом сервере будут удалены все каналы и роли "
                "(кроме @everyone).\n\nПродолжить?",
            )
            if not confirmed:
                return

        self.stop_event.clear()
        self.running = True
        self.start_button.configure(state="disabled")
        self.stop_button.configure(state="normal")
        self.connect_button.configure(state="disabled")
        self._set_status("Клонирование...", INFO_COLOR)
        src_display = self._guild_name(source_id) or source_id
        dst_display = self._guild_name(target_id) or target_id
        self._thread_log(
            f"Начинаю клонирование: «{src_display}» → «{dst_display}»", "info"
        )
        threading.Thread(
            target=self._clone_worker,
            args=(token, source_id, target_id, options),
            daemon=True,
        ).start()

    def _clone_worker(
        self,
        token: str,
        source_id: str,
        target_id: str,
        options: Dict[str, bool],
    ) -> None:
        async def run() -> None:
            try:
                timeout = aiohttp.ClientTimeout(total=90, sock_connect=15)
                async with aiohttp.ClientSession(timeout=timeout) as session:
                    headers, user, error = await detect_auth(
                        session, token, self.stop_event
                    )
                    if error == "остановлено":
                        self.events.put(
                            (
                                "done",
                                True,
                                "Остановлено. Клонирование отменено.",
                                True,
                            )
                        )
                        return
                    if error:
                        self.events.put(
                            ("done", False, f"Авторизация: {error}", False)
                        )
                        return
                    username = str((user or {}).get("username") or "?")
                    self._thread_log(
                        f"Авторизация успешна: @{username}", "muted"
                    )
                    engine = ClonerEngine(
                        headers or {},
                        self.stop_event,
                        log=self._thread_log,
                        status=lambda text: self.events.put(
                            ("status", text, INFO_COLOR)
                        ),
                    )
                    try:
                        stats = await engine.clone(
                            session, source_id, target_id, options
                        )
                    except _Stopped:
                        self.events.put(
                            (
                                "done",
                                True,
                                self._format_stats(engine.stats, stopped=True),
                                True,
                            )
                        )
                        return
                    except ClonerError as exc:
                        self.events.put(
                            ("done", False, f"Ошибка: {exc}", False)
                        )
                        return
                    self.events.put(
                        ("done", True, self._format_stats(stats), False)
                    )
            except Exception as exc:  # noqa: BLE001
                self.events.put(
                    ("done", False, f"Ошибка: {type(exc).__name__}: {exc}", False)
                )

        asyncio.run(run())

    def _on_stop(self) -> None:
        if not self.running:
            return
        self.stop_event.set()
        self.stop_button.configure(state="disabled")
        self._set_status("Остановка...", WARN_COLOR)
        self._thread_log("Остановка по запросу пользователя...", "warn")

    def _on_close(self) -> None:
        self._alive = False
        self.stop_event.set()
        try:
            self.root.destroy()
        except Exception:
            pass


def main() -> int:
    app = DiscordClonerApp()
    app.root.mainloop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())







