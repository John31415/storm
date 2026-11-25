import os
import shutil
import tempfile
from pathlib import Path

from storm.application.interfaces.artifact_store import (
    ArtifactAlreadyExists,
    ArtifactNotFound,
    ArtifactStore,
    InvalidArtifactKey,
)


class FilesystemArtifactStore(ArtifactStore):
    def __init__(self, root: Path | str) -> None:
        self._root = Path(root).resolve()

    def _resolve(self, key: str) -> Path:
        if not key or Path(key).is_absolute():
            raise InvalidArtifactKey(key)
        target = (self._root / key).resolve()
        if target == self._root or not target.is_relative_to(self._root):
            raise InvalidArtifactKey(key)
        return target

    def save(self, key: str, source_path: Path) -> str:
        target = self._resolve(key)
        source = Path(source_path)
        if not source.is_file():
            raise FileNotFoundError(source)
        if target.exists():
            raise ArtifactAlreadyExists(key)

        target.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(dir=target.parent, prefix=".tmp-")
        tmp = Path(tmp_name)
        try:
            with os.fdopen(fd, "wb") as out, source.open("rb") as src:
                shutil.copyfileobj(src, out)
                out.flush()
                os.fsync(out.fileno())
            try:
                # Publicación atómica que falla si el destino ya existe.
                os.link(tmp, target)
            except FileExistsError:
                raise ArtifactAlreadyExists(key) from None
        finally:
            tmp.unlink(missing_ok=True)
        return key

    def open_local(self, ref: str) -> Path:
        target = self._resolve(ref)
        if not target.is_file():
            raise ArtifactNotFound(ref)
        return target

    def exists(self, ref: str) -> bool:
        return self._resolve(ref).is_file()
