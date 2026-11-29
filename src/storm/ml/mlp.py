from __future__ import annotations

from typing import Any

import numpy as np
import pandas as pd
from sklearn.metrics import accuracy_score, f1_score
from sklearn.model_selection import train_test_split
from sklearn.preprocessing import MinMaxScaler

from storm.ml.common import TrainingResult
from storm.domain.job import Algorithm
from storm.domain.job_params import validate_params

_MIN_ROWS = 20


def softmax(Z: np.ndarray) -> np.ndarray:
    expZ = np.exp(Z - np.max(Z, axis=0, keepdims=True))
    return expZ / np.sum(expZ, axis=0, keepdims=True)


def one_hot(Y: np.ndarray, C: int) -> np.ndarray:
    return np.eye(C, dtype=np.float32)[Y].T


def forward_propagation(W1, b1, W2, b2, X):
    Z1 = W1 @ X + b1
    A1 = np.maximum(Z1, 0)

    Z2 = W2 @ A1 + b2
    A2 = softmax(Z2)

    return Z1, A1, Z2, A2


def backward_propagation(X, Y, Z1, A1, A2, W2, n_classes):
    m = X.shape[1]

    one_hot_Y = one_hot(Y, n_classes)

    dZ2 = A2 - one_hot_Y

    dW2 = dZ2 @ A1.T / m
    db2 = np.sum(dZ2, axis=1, keepdims=True) / m

    dZ1 = W2.T @ dZ2 * (Z1 > 0)

    dW1 = dZ1 @ X.T / m
    db1 = np.sum(dZ1, axis=1, keepdims=True) / m

    return dW1, db1, dW2, db2


def _cross_entropy_loss(Z: np.ndarray, Y: np.ndarray) -> float:
    """
    Numerically stable multiclass cross-entropy.

    Z: logits with shape (n_classes, n_samples).
    Y: encoded labels with shape (n_samples,).
    """

    max_logits = np.max(Z, axis=0, keepdims=True)

    logsumexp = max_logits.ravel() + np.log(np.sum(np.exp(Z - max_logits), axis=0))

    correct_logits = Z[Y, np.arange(Y.shape[0])]

    return float(np.mean(logsumexp - correct_logits))


class MLPClassifier:

    def __init__(self, W1, b1, W2, b2, scaler, classes, features):
        self.W1 = W1
        self.b1 = b1
        self.W2 = W2
        self.b2 = b2

        self.scaler = scaler
        self.classes_ = classes
        self.features = features

    def _prepare_input(self, X):
        if isinstance(X, pd.DataFrame):
            X = X.loc[:, self.features].to_numpy(dtype=np.float32)
        else:
            X = np.asarray(X, dtype=np.float32)

        if X.ndim == 1:
            X = X.reshape(1, -1)

        X = self.scaler.transform(X)

        return X.astype(np.float32).T

    def predict_proba(self, X):
        X = self._prepare_input(X)

        _, _, _, A2 = forward_propagation(
            self.W1,
            self.b1,
            self.W2,
            self.b2,
            X,
        )

        return A2.T

    def predict(self, X):
        probabilities = self.predict_proba(X)
        predictions = np.argmax(probabilities, axis=1)

        return self.classes_[predictions]


def train_mlp(
    df: pd.DataFrame, target: str | None, params: dict[str, Any]
) -> TrainingResult:

    if target not in df.columns:
        raise ValueError(f"Target column '{target}' not found.")

    # --------------------------------------------------
    # Parameter validation
    # --------------------------------------------------

    params = validate_params(Algorithm.MLP, params)

    test_size = params.get("test_size", 0.2)
    random_state = params.get("random_state", 42)

    n_hidden = params.get("hidden_layer_size", 64)
    max_epochs = params.get("max_iter", 100)

    # Internal hyperparameters.
    # These do not change Storm's external parameter contract.

    learning_rate = 0.01
    l2_lambda = 0.0001

    validation_size = 0.10
    patience = 10
    min_delta = 1e-5

    # --------------------------------------------------
    # Data preparation
    # --------------------------------------------------

    features = [column for column in df.columns if column != target]

    X_df = df[features].apply(pd.to_numeric, errors="coerce")
    Y_series = pd.to_numeric(df[target], errors="coerce")

    valid_rows = X_df.notna().all(axis=1) & Y_series.notna()

    rows_dropped = int((~valid_rows).sum())

    X = X_df.loc[valid_rows].to_numpy(dtype=np.float32)
    Y = Y_series.loc[valid_rows].to_numpy()

    if X.shape[0] < _MIN_ROWS:
        raise ValueError(f"Filas utilizables insuficientes: {X.shape[0]}")

    if np.all(Y == np.floor(Y)):
        Y = Y.astype(np.int64)

    classes = np.unique(Y)
    n_classes = len(classes)

    if n_classes < 2:
        raise ValueError("MLP requiere al menos dos clases.")

    if X.shape[0] <= n_classes:
        raise ValueError("No hay suficientes ejemplos para entrenar MLP.")

    # --------------------------------------------------
    # Train / test split
    # --------------------------------------------------

    X_train_full, X_test, Y_train_raw, Y_test = train_test_split(
        X,
        Y,
        test_size=test_size,
        random_state=random_state,
        stratify=Y,
    )

    # Encode target labels.
    Y_train_full = np.searchsorted(classes, Y_train_raw)

    # --------------------------------------------------
    # Train / validation split
    # --------------------------------------------------

    # Validation data is separated from the training data.
    # The test set remains completely untouched until evaluation.

    validation_enabled = False

    X_train = X_train_full
    Y_train = Y_train_full

    X_val = None
    Y_val = None

    class_counts = np.bincount(
        Y_train_full,
        minlength=n_classes,
    )

    n_validation = max(
        n_classes,
        int(np.ceil(len(Y_train_full) * validation_size)),
    )

    # Stratified validation requires at least two samples per
    # class and enough samples for both resulting partitions.

    can_split_validation = (
        class_counts.min() >= 2
        and n_validation >= n_classes
        and len(Y_train_full) - n_validation >= n_classes
    )

    if can_split_validation:
        try:
            X_train, X_val, Y_train, Y_val = train_test_split(
                X_train_full,
                Y_train_full,
                test_size=n_validation,
                random_state=random_state,
                stratify=Y_train_full,
            )

            validation_enabled = True

        except ValueError:
            # For very small or unusual datasets, continue
            # without validation rather than breaking training.
            X_train = X_train_full
            Y_train = Y_train_full

            X_val = None
            Y_val = None

    # --------------------------------------------------
    # Feature scaling
    # --------------------------------------------------

    scaler = MinMaxScaler()

    # Fit exclusively on the samples used for optimization.
    X_train = scaler.fit_transform(X_train).astype(np.float32)

    if validation_enabled:
        X_val = scaler.transform(X_val).astype(np.float32)

    # --------------------------------------------------
    # Network input preparation
    # --------------------------------------------------

    # Network expects samples in columns.

    X_train = X_train.T

    if validation_enabled:
        X_val_network = X_val.T

    m = X_train.shape[1]
    n_x = X_train.shape[0]

    # --------------------------------------------------
    # Training configuration
    # --------------------------------------------------

    # Adapt batch size to dataset size to avoid unnecessarily
    # large or small mini-batches.

    if m < 1000:
        batch_size = 32
    elif m < 20000:
        batch_size = 64
    else:
        batch_size = 128

    batch_size = min(batch_size, m)

    # --------------------------------------------------
    # Parameter initialization
    # --------------------------------------------------

    rng = np.random.default_rng(random_state)

    # He initialization for the ReLU hidden layer.

    W1 = (
        rng.standard_normal((n_hidden, n_x), dtype=np.float32) * np.sqrt(2.0 / n_x)
    ).astype(np.float32)

    b1 = np.zeros((n_hidden, 1), dtype=np.float32)

    # Xavier initialization for the softmax output layer.

    W2 = (
        rng.standard_normal(
            (n_classes, n_hidden),
            dtype=np.float32,
        )
        * np.sqrt(2.0 / (n_hidden + n_classes))
    ).astype(np.float32)

    b2 = np.zeros((n_classes, 1), dtype=np.float32)

    # --------------------------------------------------
    # Mini-batch gradient descent with early stopping
    # --------------------------------------------------

    best_val_loss = float("inf")
    best_weights = None

    epochs_without_improvement = 0
    epochs_trained = 0

    for epoch in range(max_epochs):

        permutation = rng.permutation(m)

        for i in range(0, m, batch_size):

            indices = permutation[i : i + batch_size]

            X_batch = X_train[:, indices]
            Y_batch = Y_train[indices]

            Z1, A1, Z2, A2 = forward_propagation(
                W1,
                b1,
                W2,
                b2,
                X_batch,
            )

            dW1, db1, dW2, db2 = backward_propagation(
                X_batch,
                Y_batch,
                Z1,
                A1,
                A2,
                W2,
                n_classes,
            )

            # L2 regularization on weights, not biases.

            dW1 += l2_lambda * W1
            dW2 += l2_lambda * W2

            # Gradient descent update.

            W1 -= learning_rate * dW1
            b1 -= learning_rate * db1

            W2 -= learning_rate * dW2
            b2 -= learning_rate * db2

        epochs_trained = epoch + 1

        # --------------------------------------------------
        # Validation and early stopping
        # --------------------------------------------------

        if validation_enabled:

            Z1_val, A1_val, Z2_val, A2_val = forward_propagation(
                W1,
                b1,
                W2,
                b2,
                X_val_network,
            )

            val_loss = _cross_entropy_loss(
                Z2_val,
                Y_val,
            )

            if val_loss < best_val_loss - min_delta:

                best_val_loss = val_loss

                epochs_without_improvement = 0

                # Save the best model parameters.

                best_weights = (
                    W1.copy(),
                    b1.copy(),
                    W2.copy(),
                    b2.copy(),
                )

            else:
                epochs_without_improvement += 1

            if epochs_without_improvement >= patience:
                break

    # --------------------------------------------------
    # Restore best model
    # --------------------------------------------------

    if best_weights is not None:

        W1, b1, W2, b2 = best_weights

    # --------------------------------------------------
    # Model construction
    # --------------------------------------------------

    model = MLPClassifier(
        W1=W1,
        b1=b1,
        W2=W2,
        b2=b2,
        scaler=scaler,
        classes=classes,
        features=features,
    )

    # --------------------------------------------------
    # Evaluation
    # --------------------------------------------------

    predictions = model.predict(X_test)

    metrics = {
        "accuracy": float(accuracy_score(Y_test, predictions)),
        "f1_macro": float(f1_score(Y_test, predictions, average="macro")),
        "n_train": int(m),
        "n_test": int(len(X_test)),
        "rows_dropped": rows_dropped,
        "n_classes": int(n_classes),
        "n_features": int(len(features)),
        "n_iter": int(epochs_trained),
    }

    bundle = {
        "model": model,
        "features": [str(f) for f in features],
        "target": target,
    }

    return TrainingResult(bundle=bundle, metrics=metrics)
