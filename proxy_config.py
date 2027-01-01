# -*- coding: utf-8 -*-
import os
from typing import Any, Mapping, Optional
from urllib.parse import unquote, urlparse

_SUPPORTED_SCHEMES = {
    "http": "http",
    "https": "http",
    "socks4": "socks4",
    "socks4a": "socks4",
    "socks5": "socks5",
    "socks5h": "socks5",
}


def resolve_proxy_url(env: Optional[Mapping[str, str]] = None) -> Optional[str]:
    """从环境变量读取代理地址，优先使用 PROXY_URL。"""
    source = os.environ if env is None else env
    for key in (
        "PROXY_URL",
        "ALL_PROXY",
        "all_proxy",
        "HTTPS_PROXY",
        "https_proxy",
        "HTTP_PROXY",
        "http_proxy",
    ):
        value = (source.get(key) or "").strip()
        if value:
            return value
    return None


def parse_telethon_proxy(proxy_url: Optional[str]) -> Optional[dict[str, Any]]:
    """将代理 URL 解析为 Telethon TelegramClient 可接受的 proxy 配置字典。"""
    if not proxy_url or not proxy_url.strip():
        return None
    parsed = urlparse(proxy_url.strip())
    scheme = (parsed.scheme or "").lower()
    if scheme not in _SUPPORTED_SCHEMES:
        raise ValueError(f"Unsupported proxy scheme: {parsed.scheme!r}")
    if not parsed.hostname or parsed.port is None:
        raise ValueError(f"Proxy URL must include host and port: {proxy_url!r}")

    cfg: dict[str, Any] = {
        "proxy_type": _SUPPORTED_SCHEMES[scheme],
        "addr": parsed.hostname,
        "port": parsed.port,
        "rdns": True,
    }
    if parsed.username is not None:
        cfg["username"] = unquote(parsed.username)
    if parsed.password is not None:
        cfg["password"] = unquote(parsed.password)
    return cfg
