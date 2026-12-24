"""PostgreSQL network diagnostics without exposing connection credentials."""

import asyncio
import urllib.parse


async def diagnose_postgres_network(database_url: str, logger) -> tuple[bool, str]:
    """Проверяет DNS и TCP до PostgreSQL без использования или вывода пароля."""
    try:
        parsed = urllib.parse.urlsplit(database_url)
        host = parsed.hostname
        port = parsed.port or 5432
        if not host:
            logger.error("PostgreSQL диагностика: в DATABASE_URL не удалось определить hostname")
            return False, "invalid_host"

        loop = asyncio.get_running_loop()
        try:
            addresses = await asyncio.wait_for(
                loop.getaddrinfo(host, port, type=__import__("socket").SOCK_STREAM),
                timeout=5,
            )
        except Exception as exc:
            logger.error(
                "PostgreSQL диагностика: DNS не разрешился для host=%s port=%s; error=%s",
                host, port, type(exc).__name__,
            )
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
    except Exception as exc:
        logger.error("PostgreSQL диагностика: непредвиденная ошибка %s", type(exc).__name__)
        return False, "diagnostic_error"

