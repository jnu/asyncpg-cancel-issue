"""Repro premature async session cancellation with asyncio and anyio.

Run:
    DB=... USER=... PW=... uv run python repro.py
"""

import asyncio
import os
from sqlalchemy.ext.asyncio import create_async_engine, async_sessionmaker
from sqlalchemy import text
import anyio


DB = os.getenv("DB")
USER = os.getenv("USER")
PW = os.getenv("PW")
DATABASE_URL = f"postgresql+asyncpg://{USER}:{PW}@localhost:5432/{DB}"


engine = create_async_engine(
    DATABASE_URL,
    echo=True,
    pool_size=1,
    max_overflow=0,
)


AsyncSessionLocal = async_sessionmaker(
    engine,
    expire_on_commit=False
)


async def set_up_table():
    """Create an empty table for the issue."""
    async with AsyncSessionLocal() as session:
        await session.execute(text("CREATE TABLE IF NOT EXISTS asyncpg_issue (id SERIAL PRIMARY KEY, name VARCHAR(255))"))
        await session.execute(text("DELETE FROM asyncpg_issue"))
        await session.commit()
        print("repro: done creating table")


async def insert_session(timeout: int):
    """Try to insert stuff into the database in a long-lived connection.

    Tries to insert in response to a cancellation, then commit.

    Args:
        timeout: How long to sleep before inserting after the first insert.
    """
    async with AsyncSessionLocal() as session:
        try:
            print("long_lived_session: first select")
            await session.execute(text("INSERT INTO asyncpg_issue (name) VALUES ('first insert')"))
            print("long_lived_session: sleeping for 10s")
            await asyncio.sleep(timeout)
            print("long_lived_session: done sleeping")
            await session.execute(text("INSERT INTO asyncpg_issue (name) VALUES ('insert after timeout')"))
        except asyncio.CancelledError as e:
            print(f"long_lived_session: error: {e}")
            await session.execute(text("INSERT INTO asyncpg_issue (name) VALUES ('insert in exception handler')"))
            await session.commit()
        finally:
            await session.commit()
            print("long_lived_session: done committing")
            
        print("long_lived_session: done executing")
    print("long_lived_session: closed")


async def interrupt_session(task, timeout: int):
    """Cancel a long-lived session after a timeout.

    Args:
        task: The task to interrupt.
        timeout: How long to sleep before interrupting.
    """
    print("interrupt_session: sleeping for 1s")
    await asyncio.sleep(timeout)
    print("interrupt_session: cancelling task")
    task.cancel_scope.cancel()
    print("interrupt_session: done")


async def repro():
    """Small reproduction of the issue."""
    print("repro: setting up table")
    await set_up_table()
    print("repro: starting")
    async with anyio.create_task_group() as tg:
        tg.start_soon(insert_session, 2)
        asyncio.create_task(interrupt_session(tg, 1))
    await anyio.sleep(3)
    await asyncio.create_task(insert_session(1))

    print("repro: done")


if __name__ == "__main__":
    asyncio.run(repro())