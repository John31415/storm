import pytest

from storm.domain.job import Algorithm
from storm.domain.job_params import InvalidParams, validate_params

VALID = [
    (Algorithm.LINEAR_REGRESSION, {"test_size": 0.3, "random_state": 7}),
    (Algorithm.TFIDF_LOGREG, {"max_features": 500, "max_iter": 50}),
    (Algorithm.KMEANS, {"n_clusters": 3, "n_init": 2, "features": ["a", "b"]}),
    (Algorithm.MLP, {"hidden_layer_size": 16, "max_iter": 10}),
]

INVALID = [
    (Algorithm.MLP, {"max_iter": 0}),
    (Algorithm.MLP, {"max_iter": 2001}),
    (Algorithm.MLP, {"max_iter": 5.0}),
    (Algorithm.MLP, {"max_iter": "5"}),
    (Algorithm.MLP, {"max_iter": True}),
    (Algorithm.MLP, {"hidden_layer_size": 0}),
    (Algorithm.MLP, {"hidden_layer_size": 1025}),
    (Algorithm.TFIDF_LOGREG, {"max_features": 99}),
    (Algorithm.TFIDF_LOGREG, {"max_features": 200001}),
    (Algorithm.TFIDF_LOGREG, {"max_iter": 2001}),
    (Algorithm.KMEANS, {"n_clusters": 1}),
    (Algorithm.KMEANS, {"n_clusters": 51}),
    (Algorithm.KMEANS, {"n_clusters": 5.7}),
    (Algorithm.KMEANS, {"n_init": 0}),
    (Algorithm.KMEANS, {"n_init": 101}),
    (Algorithm.KMEANS, {"features": []}),
    (Algorithm.KMEANS, {"features": "x"}),
    (Algorithm.KMEANS, {"features": ["a", ""]}),
    (Algorithm.LINEAR_REGRESSION, {"test_size": 0}),
    (Algorithm.LINEAR_REGRESSION, {"test_size": 1}),
    (Algorithm.LINEAR_REGRESSION, {"test_size": "0.3"}),
    (Algorithm.LINEAR_REGRESSION, {"test_size": True}),
    (Algorithm.LINEAR_REGRESSION, {"test_size": float("nan")}),
    (Algorithm.LINEAR_REGRESSION, {"random_state": -1}),
    (Algorithm.LINEAR_REGRESSION, {"random_state": 2**32}),
    (Algorithm.LINEAR_REGRESSION, {"alpha": 1}),
    (Algorithm.MLP, {"n_clusters": 3}),  # parámetro de otro algoritmo
]


@pytest.mark.parametrize("algorithm, params", VALID)
def test_valid_params_are_accepted(algorithm, params):
    assert validate_params(algorithm, params) == params


@pytest.mark.parametrize("algorithm", list(Algorithm))
def test_empty_params_are_valid(algorithm):
    assert validate_params(algorithm, {}) == {}


@pytest.mark.parametrize("algorithm, params", INVALID)
def test_invalid_params_are_rejected(algorithm, params):
    with pytest.raises(InvalidParams):
        validate_params(algorithm, params)


def test_unknown_param_message_lists_allowed_ones():
    with pytest.raises(InvalidParams) as info:
        validate_params(Algorithm.MLP, {"alpha": 1})
    assert "alpha" in str(info.value) and "max_iter" in str(info.value)


def test_all_errors_are_reported_together():
    with pytest.raises(InvalidParams) as info:
        validate_params(Algorithm.MLP, {"max_iter": 0, "hidden_layer_size": 0})
    assert "max_iter" in str(info.value) and "hidden_layer_size" in str(info.value)


def test_params_must_be_an_object():
    with pytest.raises(InvalidParams):
        validate_params(Algorithm.MLP, [])
