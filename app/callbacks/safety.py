from __future__ import annotations

import asyncio
import hashlib
import hmac
import ipaddress
import socket
from urllib.parse import urlsplit

BLOCKED_HOSTNAMES = {"localhost", "metadata.google.internal"}


class UnsafeCallbackURL(ValueError):
    """The callback would reach an address inside the operator's network."""


def _is_private(address: ipaddress.IPv4Address | ipaddress.IPv6Address) -> bool:
    if isinstance(address, ipaddress.IPv6Address) and address.ipv4_mapped:
        address = address.ipv4_mapped
    return not address.is_global or address.is_multicast


def check_callback_host(url: str) -> str:
    """Reject callback URLs whose host is visibly internal. Returns the host."""
    host = (urlsplit(url).hostname or "").strip(".").lower()
    if not host:
        raise UnsafeCallbackURL("callback_url has no host")
    if host in BLOCKED_HOSTNAMES or host.endswith(".localhost"):
        raise UnsafeCallbackURL("callback_url points to a local host")
    try:
        address = ipaddress.ip_address(host)
    except ValueError:
        return host
    if _is_private(address):
        raise UnsafeCallbackURL("callback_url points to a private or reserved address")
    return host


async def ensure_public_destination(url: str) -> None:
    """Resolve the host right before sending and refuse internal addresses.

    Checking at submit time alone is not enough: a public name can later
    resolve to 127.0.0.1 or a cloud metadata address.
    """
    host = check_callback_host(url)
    try:
        ipaddress.ip_address(host)
        return
    except ValueError:
        pass
    port = urlsplit(url).port or 443
    loop = asyncio.get_running_loop()
    try:
        infos = await loop.getaddrinfo(host, port, type=socket.SOCK_STREAM)
    except socket.gaierror as exc:
        raise UnsafeCallbackURL(f"callback host does not resolve: {host}") from exc
    for info in infos:
        address = ipaddress.ip_address(info[4][0].split("%")[0])
        if _is_private(address):
            raise UnsafeCallbackURL("callback host resolves to a private or reserved address")


def sign_callback(body: bytes, secret: str, timestamp: int) -> str:
    signed = str(timestamp).encode() + b"." + body
    digest = hmac.new(secret.encode(), signed, hashlib.sha256).hexdigest()
    return f"t={timestamp},v1={digest}"
