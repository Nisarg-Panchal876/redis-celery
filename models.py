from sqlalchemy import Column,Integer,String,Enum,DateTime

from database import Base
import enum

class LogLevel(enum.Enum):
    INFO = "INFO"
    WARNING = "WARNING"
    ERROR = "ERROR"
    CRITICAL = "CRITICAL"


class LogEntry(Base):

    __tablename__ = "logs"

    id = Column(Integer, primary_key=True, index=True)

    service_name = Column(String)

    level = Column(Enum(LogLevel))

    message = Column(String)

    timestamp = Column(DateTime(timezone=True))