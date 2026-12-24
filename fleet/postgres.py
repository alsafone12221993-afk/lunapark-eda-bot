"""Network diagnostics for PostgreSQL and external API egress.

The checks never log database credentials or API tokens. Auxiliary endpoint
failures are informational and do not prevent the bot from starting.
"""

from __future__ import annotations

import asyncio
import socket
import ssl
import struct
import urllib.parse

import aiohttp


EGRESS_ENDPOINTS = (
    ("Yandex Fleet API", "fleet-api.taxi.yandex.net", 443),
    ("Google Sheets API", "sheets.googleapis.com", 443),
    ("Google OAuth", "oauth2.googleapis.com", 443),
)


async def _probe_tls_endpoint(label: str, host: str, port: int, logger, timeout: float = 6.0) -> bool:
    """Resolve a host and complete a TLS handshake without sending credentials."""
    loop = asyncio.get_running_loop()
    try:
        addresses = await asyncio.wait_for(
            loop.getaddrinfo(host, port, type=socket.SOCK_STREAM),
            timeout=timeout,
        )
        resolved = sorted({str(item[4][0]) for item in addresses if item and item[4]})
        logger.info(
            "Egress диагностика: DNS OK service=%s host=%s addresses=%s",
            label, host, ",".join(resolved[:5]),
        )
    except Exception as exc:
        logger.warning(
            "Egress диагностика: DNS FAIL service=%s host=%s error=%s",
            label, host, type(exc).__name__,
        )
        return False

    writer = None
    try:
        _reader, writer = await asyncio.wait_for(
            asyncio.open_connection(
                host,
                port,
                ssl=ssl.create_default_context(),
                server_hostname=host,
            ),
            timeout=timeout,
        )
        logger.info(
            "Egress диагностика: TLS OK service=%s host=%s port=%s",
            label, host, port,
        )
        return True
    except Exception as exc:
        logger.warning(
            "Egress диагностика: TLS FAIL service=%s host=%s port=%s error=%s",
            label, host, port, type(exc).__name__,
        )
        return False
    finally:
        if writer is not None:
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass


async def _probe_postgres_ssl(host: str, port: int, logger, timeout: float = 8.0) -> bool:
    """Perform PostgreSQL SSLRequest + TLS handshake, without authenticating."""
    writer = None
    try:
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(host, port),
            timeout=timeout,
        )
        # PostgreSQL SSLRequest: length=8, request code=80877103.
        writer.write(struct.pack("!II", 8, 80877103))
        await asyncio.wait_for(writer.drain(), timeout=timeout)
        response = await asyncio.wait_for(reader.readexactly(1), timeout=timeout)
        if response != b"S":
            logger.warning(
                "PostgreSQL диагностика: сервер не подтвердил SSL (response=%r); ожидался S",
                response,
            )
            return False

        await asyncio.wait_for(
            writer.start_tls(
                ssl.create_default_context(),
                server_hostname=host,
                ssl_handshake_timeout=timeout,
            ),
            timeout=timeout,
        )
        logger.info(
            "PostgreSQL диагностика: SSL handshake OK host=%s port=%s",
            host, port,
        )
        return True
    except Exception as exc:
        logger.warning(
            "PostgreSQL диагностика: SSL handshake FAIL host=%s port=%s error=%s",
            host, port, type(exc).__name__,
        )
        return False
    finally:
        if writer is not None:
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass


async def _log_outbound_ip(logger, timeout: float = 6.0) -> None:
    """Log the public egress IP returned by a simple HTTPS echo service."""
    try:
        client_timeout = aiohttp.ClientTimeout(total=timeout, connect=timeout)
        async with aiohttp.ClientSession(timeout=client_timeout) as session:
            async with session.get("https://api.ipify.org") as response:
                ip = (await response.text()).strip()
                if response.status == 200 and ip and len(ip) <= 64:
                    logger.info("Egress диагностика: outbound_ip=%s", ip)
                else:
                    logger.warning(
                        "Egress диагностика: outbound IP service returned HTTP %s",
                        response.status,
                    )
    except Exception as exc:
        logger.warning(
            "Egress диагностика: outbound IP не определён; error=%s",
            type(exc).__name__,
        )


async def _diagnose_external_egress(logger) -> None:
    """Run auxiliary connectivity checks in parallel; never raise to the caller."""
    checks = [
        _probe_tls_endpoint(label, host, port, logger)
        for label, host, port in EGRESS_ENDPOINTS
    ]
    checks.append(_log_outbound_ip(logger))
    results = await asyncio.gather(*checks, return_exceptions=True)
    for result in results:
        if isinstance(result, BaseException):
            logger.warning(
                "Egress диагностика: дополнительная проверка завершилась ошибкой %s",
                type(result).__name__,
            )


async def diagnose_postgres_network(database_url: str, logger) -> tuple[bool, str]:
    """Проверяет DNS/TCP PostgreSQL и отдельно диагностирует внешний HTTPS-доступ.

    Результат функции зависит только от доступности PostgreSQL. Проблемы
    Yandex Fleet API, Google API или сервиса определения IP не блокируют запуск.
    """
    try:
        parsed = urllib.parse.urlsplit(database_url)
        host = parsed.hostname
        port = parsed.port or 5432
        sslmode = urllib.parse.parse_qs(parsed.query).get("sslmode", [None])[0]
        if sslmode:
            logger.info("PostgreSQL диагностика: DATABASE_URL sslmode=%s", sslmode)
        else:
            logger.warning("PostgreSQL диагностика: sslmode отсутствует в параметрах DATABASE_URL")
        if not host:
            logger.error("PostgreSQL диагностика: в DATABASE_URL не удалось определить hostname")
            await _diagnose_external_egress(logger)
            return False, "invalid_host"

        # Проверяем другие внешние сервисы параллельно с PostgreSQL.
        egress_task = asyncio.create_task(_diagnose_external_egress(logger))

        loop = asyncio.get_running_loop()
        try:
            addresses = await asyncio.wait_for(
                loop.getaddrinfo(host, port, type=socket.SOCK_STREAM),
                timeout=5,
            )
        except Exception as exc:
            logger.error(
                "PostgreSQL диагностика: DNS не разрешился для host=%s port=%s; error=%s",
                host, port, type(exc).__name__,
            )
            await egress_task
            return False, "dns"

        resolved = sorted({str(item[4][0]) for item in addresses if item and item[4]})
        logger.info(
            "PostgreSQL диагностика: DNS OK host=%s port=%s addresses=%s",
            host, port, ",".join(resolved[:5]),
        )

        writer = None
        try:
            reader, writer = await asyncio.wait_for(
                asyncio.open_connection(host, port),
                timeout=5,
            )
            del reader
            logger.info("PostgreSQL диагностика: TCP OK host=%s port=%s", host, port)
            await _probe_postgres_ssl(host, port, logger)
            return True, "tcp_ok"
        except Exception as exc:
            logger.error(
                "PostgreSQL диагностика: TCP не подключился host=%s port=%s; error=%s",
                host, port, type(exc).__name__,
            )
            return False, "tcp"
        finally:
            if writer is not None:
                writer.close()
                try:
                    await writer.wait_closed()
                except Exception:
                    pass
            await egress_task
    except Exception as exc:
        logger.error("PostgreSQL диагностика: непредвиденная ошибка %s", type(exc).__name__)
        return False, "diagnostic_error"
