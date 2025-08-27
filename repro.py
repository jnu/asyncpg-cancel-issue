"""Experiments with premature async connection cancellation.

Run:
    DB=... USER=... PW=... uv run python repro.py
"""

from rich.logging import RichHandler
from rich.console import Console
from functools import cache
import logging

# Set all loggers to DEBUG level
logging.basicConfig(level=logging.DEBUG, handlers=[RichHandler(rich_tracebacks=True)])
c = Console()

import asyncio
import anyio

import os
from sqlalchemy.ext.asyncio import create_async_engine, async_sessionmaker, AsyncSession
from sqlalchemy import text


# Database connection details
DB = os.getenv("DB")
USER = os.getenv("USER")
PW = os.getenv("PW")
HOST = os.getenv("HOST", "localhost")
PORT = os.getenv("PORT", "5432")
DATABASE_URL = f"postgresql+asyncpg://{USER}:{PW}@{HOST}:{PORT}/{DB}"


@cache
def get_session_maker():
    """Lazily instantiate the engine and session maker."""
    engine = create_async_engine(
        DATABASE_URL,
        echo=True,
        pool_size=10,
        max_overflow=0,
        pool_pre_ping=True,
    )
    return async_sessionmaker(
        engine,
        expire_on_commit=False,
    )


def get_session() -> AsyncSession:
    """Get a new session from the session maker."""
    return get_session_maker()()


def configure_logging(toggle: bool):
    """Turn loggers on or off."""
    for name in sorted(logging.root.manager.loggerDict.keys()):
        logger = logging.getLogger(name)
        logger.setLevel(logging.DEBUG if toggle else logging.ERROR)


async def setup():
    """Create an empty table for the issue."""
    async with get_session() as session:
        await session.execute(text("DROP TABLE IF EXISTS asyncpg_issue"))
        await session.execute(text("CREATE TABLE asyncpg_issue (id SERIAL PRIMARY KEY, test VARCHAR(255), mode VARCHAR(255), step VARCHAR(255))"))
        await session.commit()
    configure_logging(True)


async def naive_short_tx(test: str, mode: str, timeout: int):
    """Try to insert stuff into the database in a series of short connections.
    
    Args:
        test: A label for the test.
        mode: The mode of the test.
        timeout: How long to sleep before inserting after the first insert.
    """
    try:
        async with get_session() as session:
            await session.execute(text(f"INSERT INTO asyncpg_issue (test, mode, step) VALUES ('{test}', '{mode}', 'first insert')"))
            await session.commit()
        await asyncio.sleep(timeout)
        async with get_session() as session:
            await session.execute(text(f"INSERT INTO asyncpg_issue (test, mode, step) VALUES ('{test}', '{mode}', 'second insert')"))
            await session.commit()
    except BaseException as e:
        async with get_session() as session:
            await session.execute(text(f"INSERT INTO asyncpg_issue (test, mode, step) VALUES ('{test}', '{mode}', 'insert from exception handler')"))
            await session.commit()
        c.print(f"{test}/{mode}: error: {e}", style="bold red")
        return


async def short_txs_plus_new_task(test: str, mode: str, timeout: int):
    """Try to insert stuff into the database in a series of short connections.

    Tries to insert in response to a cancellation, then commit.

    Args:
        test: A label for the test.
        mode: The mode of the test.
        timeout: How long to sleep before inserting after the first insert.
    """
    try:
        async with get_session() as session:
            await session.execute(text(f"INSERT INTO asyncpg_issue (test, mode, step) VALUES ('{test}', '{mode}', 'first insert')"))
            await session.commit()
        await asyncio.sleep(timeout)
        async with get_session() as session:
            await session.execute(text(f"INSERT INTO asyncpg_issue (test, mode, step) VALUES ('{test}', '{mode}', 'second insert')"))
            await session.commit()
    except BaseException as e:
        c.print(f"{test}/{mode}: error: {e}", style="bold red")
        async def _defy_the_exception():
            c.print("Defying the exception by inserting something new in a new task", style="green bold")
            async with get_session() as session:
                await session.execute(text(f"INSERT INTO asyncpg_issue (test, mode, step) VALUES ('{test}', '{mode}', 'insert from exception handler')"))
                await session.commit()
            c.print("Done defying the exception", style="green bold")
        asyncio.create_task(_defy_the_exception())
        return


async def long_tx(test: str, mode: str, timeout: int):
    """Insert stuff into the database in a long-lived connection.

    Tries to insert in response to a cancellation, then commit.

    Args:
        test: A label for the test.
        mode: The mode of the test.
        timeout: How long to sleep before inserting after the first insert.
    """
    async with get_session() as session:
        try:
            await session.execute(text(f"INSERT INTO asyncpg_issue (test, mode, step) VALUES ('{test}', '{mode}', 'first insert')"))
            await asyncio.sleep(timeout)
            await session.execute(text(f"INSERT INTO asyncpg_issue (test, mode, step) VALUES ('{test}', '{mode}', 'second insert')"))
        except asyncio.CancelledError as e:
            c.print(f"{test}/{mode}: error: {e}", style="bold red")
            await session.execute(text(f"INSERT INTO asyncpg_issue (test, mode, step) VALUES ('{test}', '{mode}', 'insert from exception handler')"))
        finally:
            await session.commit()
            c.print(f"{test}/{mode}: done committing", style="bold green")
            


async def interrupt_session(tg: anyio.abc.TaskGroup, timeout: int):
    """Cancel a task group after a timeout.

    Args:
        tg: The task group to interrupt.
        timeout: How long to sleep before interrupting.
    """
    c.print("interrupt_session: sleeping for 1s", style="bold red")
    await asyncio.sleep(timeout)
    c.print("interrupt_session: cancelling task group", style="bold red")
    tg.cancel_scope.cancel()
    c.print("interrupt_session: done", style="bold red")


async def repro():
    """Small reproduction of the issue."""
    c.rule("Setting up tests", style="bold yellow")
    await setup()

    c.print("\n\nNow testing different insert/cleanup patterns ...\n\n", style="bold yellow")

    tests =[
        long_tx,
        naive_short_tx,
        short_txs_plus_new_task,
        ]

    # For testing, we run each variant twice.
    # The first time, we will interrupt the coroutine after it makes its first insert,
    # then try to insert again in the exception handler. Then we will run the coroutine
    # again without interruption. This second run will indicate how well the engine and
    # its connection pool are able to recover from the connection termination. If the
    # pool is configured with `pool_pre_ping=True` (for example), it should recover.
    #
    # Example output:
    #
    # test=# select * from asyncpg_issue ;
    #  id |          test           |    mode     |             step
    # ----+-------------------------+-------------+-------------------------------
    #   2 | long_tx                 | normal      | first insert
    #   3 | long_tx                 | normal      | second insert
    #   4 | naive_short_tx          | interrupted | first insert
    #   5 | naive_short_tx          | normal      | first insert
    #   6 | naive_short_tx          | normal      | second insert
    #   7 | short_txs_plus_new_task | interrupted | first insert
    #   8 | short_txs_plus_new_task | interrupted | insert from exception handler
    #   9 | short_txs_plus_new_task | normal      | first insert
    #  10 | short_txs_plus_new_task | normal      | second insert

    for fn in tests:
        c.rule(f"Testing {fn.__name__}", style="bold yellow")
        async with anyio.create_task_group() as tg:
            tg.start_soon(fn, fn.__name__, "interrupted", 2)
            asyncio.create_task(interrupt_session(tg, 1))
        await anyio.sleep(3)
        await fn(fn.__name__, "normal", 1)
        await anyio.sleep(1)
        c.print("finished with", fn.__name__, style="bold yellow")


if __name__ == "__main__":
    asyncio.run(repro())