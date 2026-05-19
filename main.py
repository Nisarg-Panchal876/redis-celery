from fastapi import FastAPI
from pydantic import BaseModel
from worker import insert_log_to_db


import asyncio

from datetime import datetime
from enum import Enum

from sqlalchemy import select

from database import engine
from database import AsyncSessionLocal
from database import Base

from models import LogEntry
from models import LogLevel


class LogLevelEnum(str, Enum):
    INFO = "INFO"
    WARNING = "WARNING"
    ERROR = "ERROR"
    CRITICAL = "CRITICAL"


class LogEntryCreate(BaseModel):
    service_name: str
    level: LogLevelEnum
    message: str
    timestamp: datetime


app = FastAPI()


@app.on_event("startup")
async def startup():

    # Compose `depends_on` does not guarantee Postgres is ready to accept
    # connections. Retry briefly to avoid crash-looping the API container.
    last_exc: Exception | None = None
    for attempt in range(1, 11):
        try:
            async with engine.begin() as conn:
                await conn.run_sync(Base.metadata.create_all)
            return
        except Exception as exc:
            last_exc = exc
            await asyncio.sleep(min(0.5 * (2 ** (attempt - 1)), 5.0))

    assert last_exc is not None
    raise last_exc


@app.post("/input_log")
async def receive_log(log: LogEntryCreate):

    insert_log_to_db.delay(
        {
            "service_name": log.service_name,
            "level": log.level.value,
            "message": log.message,
            "timestamp": log.timestamp.isoformat()
        }
    )

    return {
        "status": "queued",
        "message": "Log sent to Redis queue"
    }

@app.get("/logs")
async def get_logs():

    async with AsyncSessionLocal() as session:

        result = await session.execute(
            select(LogEntry)
        )

        logs = result.scalars().all()

        return logs