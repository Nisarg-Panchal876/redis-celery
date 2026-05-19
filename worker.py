from celery import Celery
from sqlalchemy import create_engine, Column, Integer, String, DateTime, Enum
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker, declarative_base
from datetime import datetime
import enum
import os


celery_app = Celery(
    "sentinel_worker",
    broker="redis://redis:6379/0",
    backend="redis://redis:6379/0"
)

celery_app.conf.update(
    task_serializer="json",
    accept_content=["json"],
    result_serializer="json"
)

raw_database_url = os.getenv("DATABASE_URL")
if not raw_database_url:
    raise RuntimeError("DATABASE_URL environment variable is not set")

# The API container uses an async URL (postgresql+asyncpg://...). This module is
# imported by both the API and the Celery worker, but the worker uses a sync
# SQLAlchemy engine. Normalize Postgres URLs to use the psycopg (v3) driver.
database_url = make_url(raw_database_url)
if database_url.drivername.startswith("postgresql"):
    database_url = database_url.set(drivername="postgresql+psycopg")

engine = create_engine(database_url)
SessionLocal = sessionmaker(bind=engine)
Base = declarative_base()


class LogLevel(enum.Enum):
    INFO = "INFO"
    WARNING = "WARNING"
    ERROR = "ERROR"
    CRITICAL = "CRITICAL"


class SQLLogEntry(Base):
    __tablename__ = "logs"

    id = Column(Integer, primary_key=True, index=True)
    service_name = Column(String, index=True)
    # Match the API's Postgres enum type name (created from models.LogLevel)
    level = Column(Enum(LogLevel, name="loglevel"), index=True)
    message = Column(String)
    timestamp = Column(DateTime(timezone=True))


Base.metadata.create_all(bind=engine)


@celery_app.task(name="insert_log_to_db")
def insert_log_to_db(log_data: dict):

    db = SessionLocal()

    try:

        parsed_time = datetime.fromisoformat(
            log_data["timestamp"].replace("Z", "+00:00")
        )

        db_log = SQLLogEntry(
            service_name=log_data["service_name"],
            level=LogLevel(log_data["level"]),
            message=log_data["message"],
            timestamp=parsed_time
        )

        db.add(db_log)
        db.commit()

        print(f"Saved log from {db_log.service_name}")

    except Exception as e:
        db.rollback()
        print(e)

    finally:
        db.close()