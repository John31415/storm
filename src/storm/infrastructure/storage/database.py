from sqlalchemy import Engine, create_engine
from sqlalchemy.orm import DeclarativeBase, sessionmaker
from sqlalchemy.pool import StaticPool


class Base(DeclarativeBase):
    pass


def create_sqlite_engine(url: str = "sqlite:///storm.db") -> Engine:
    """check_same_thread=False: FastAPI atiende peticiones desde un pool de hilos.

    Para BD en memoria se usa StaticPool: sin él, cada conexión vería una BD vacía distinta.
    """
    options: dict = {"connect_args": {"check_same_thread": False}}
    if url in ("sqlite://", "sqlite:///:memory:"):
        options["poolclass"] = StaticPool
    return create_engine(url, **options)


def create_session_factory(engine: Engine) -> sessionmaker:
    from storm.infrastructure.storage import tables  # noqa: F401  (registra las tablas)

    Base.metadata.create_all(engine)
    return sessionmaker(engine, expire_on_commit=False)
