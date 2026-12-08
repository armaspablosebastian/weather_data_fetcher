"""
Listen to the `novedades` channel and print every notice the fetcher sends (see docs/novedades.md).

Test tool and reference for consumers (gambler). Needs the DIRECT Neon connection: LISTEN does
not work through the pooler, so a "-pooler" host is rewritten to the direct one.

Usage:
    uv run python escuchar_novedades.py               # print everything
    uv run python escuchar_novedades.py ecmwf metar   # only these types
"""

import asyncio
import json
import sys
from datetime import datetime, timezone

import asyncpg

from db_neon import CHANNEL, _load_dsn

RETRY_SECONDS = [1, 2, 5, 10, 30]


def direct_dsn(dsn: str) -> str:
    if "-pooler" in dsn:
        print("(using the direct connection: LISTEN does not work through the pooler)")
        return dsn.replace("-pooler", "")
    return dsn


async def main() -> None:
    tipos = set(sys.argv[1:])
    dsn = direct_dsn(_load_dsn())
    attempt = 0
    while True:
        lost = asyncio.Event()

        def on_notice(conn, pid, channel, payload):
            now = datetime.now(timezone.utc)
            try:
                n = json.loads(payload)
            except ValueError:
                print(now.strftime("%H:%M:%S"), "unreadable:", payload[:200])
                return
            if tipos and n.get("tipo") not in tipos:
                return
            delay = (now - datetime.fromisoformat(n["enviado"])).total_seconds() * 1000
            print(f"{now:%H:%M:%S} [{n.get('tipo')}] +{delay:.0f} ms", json.dumps(n, ensure_ascii=False))

        conn = None
        try:
            conn = await asyncpg.connect(dsn)
            conn.add_termination_listener(lambda c: lost.set())
            await conn.add_listener(CHANNEL, on_notice)
            print(f"{datetime.now(timezone.utc):%H:%M:%S} listening on '{CHANNEL}'"
                  + (f" (only {', '.join(sorted(tipos))})" if tipos else ""))
            attempt = 0
            # asyncpg only notices a dead connection when it uses it: check every 30 s
            while not lost.is_set():
                try:
                    await asyncio.wait_for(lost.wait(), timeout=30)
                except asyncio.TimeoutError:
                    await conn.execute("SELECT 1")
        except Exception as e:
            print(f"{datetime.now(timezone.utc):%H:%M:%S} connection lost: {e}")
        finally:
            if conn is not None and not conn.is_closed():
                conn.terminate()
        # on reconnect a real consumer should look in the tables for anything it missed
        wait = RETRY_SECONDS[min(attempt, len(RETRY_SECONDS) - 1)]
        attempt += 1
        print(f"reconnecting in {wait} s")
        await asyncio.sleep(wait)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
