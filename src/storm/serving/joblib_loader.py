from __future__ import annotations

import joblib
import pandas as pd

from storm.application.interfaces.artifact_store import ArtifactNotFound, ArtifactStore
from storm.application.interfaces.model_loader import (
    ArtifactUnavailable,
    LoadedModel,
    ModelLoader,
)


class _SklearnModel(LoadedModel):
    def __init__(self, model, features: list[str]) -> None:
        self._model = model
        self._features = features
        self._text = features == ["text"]

    @property
    def features(self) -> list[str]:
        return self._features

    @property
    def numeric(self) -> bool:
        return not self._text

    def predict(self, values):
        if self._text:
            raw = self._model.predict([str(values["text"])])[0]
        else:
            frame = pd.DataFrame(
                [[values[name] for name in self._features]], columns=self._features
            )
            raw = self._model.predict(frame)[0]
        return raw.item() if hasattr(raw, "item") else raw


class JoblibModelLoader(ModelLoader):
    """Carga bundles {"model", "features", "target"} generados por nuestros workers.

    joblib.load ejecuta código al deserializar: solo es aceptable porque los
    artefactos los produce nuestro propio worker en un directorio controlado.
    """

    def __init__(self, store: ArtifactStore) -> None:
        self._store = store

    def load(self, artifact_ref: str) -> LoadedModel:
        try:
            bundle = joblib.load(self._store.open_local(artifact_ref))
            return _SklearnModel(bundle["model"], list(bundle["features"]))
        except ArtifactNotFound:
            raise ArtifactUnavailable(artifact_ref) from None
        except Exception as error:
            raise ArtifactUnavailable(f"{artifact_ref}: {error}") from error
