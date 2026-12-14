import pytest

from dvc.utils.diff import diff


@pytest.mark.parametrize(
    "old_val, new_val",
    [
        (False, True),
        (True, False),
        (False, 0),
        (0, False),
        (True, 1),
        (1, True),
        (False, 0.0),
        (True, 1.0),
        (False, 5),
        (True, 0.5),
    ],
)
def test_diff_boolean_changes_have_no_numeric_diff(old_val, new_val):
    old = {"params.yaml": {"data": {"flag": old_val}}}
    new = {"params.yaml": {"data": {"flag": new_val}}}

    assert diff(old, new) == {"params.yaml": {"flag": {"old": old_val, "new": new_val}}}


@pytest.mark.parametrize(
    "old_val, new_val",
    [
        ([True, False], [1, 0]),
        (
            [{"flag": True}, {"flag": False}],
            [{"flag": 1}, {"flag": 0}],
        ),
    ],
)
def test_diff_nested_boolean_changes(old_val, new_val):
    old = {"params.yaml": {"data": {"flag": old_val}}}
    new = {"params.yaml": {"data": {"flag": new_val}}}

    assert diff(old, new) == {"params.yaml": {"flag": {"old": old_val, "new": new_val}}}


def test_diff_nested_numeric_values_unchanged():
    old = {"metrics.json": {"data": {"values": [0, {"value": 1}]}}}
    new = {"metrics.json": {"data": {"values": [0.0, {"value": 1.0}]}}}

    assert diff(old, new) == {}


def test_diff_unchanged_boolean():
    old = {"params.yaml": {"data": {"flag": False}}}
    new = {"params.yaml": {"data": {"flag": False}}}

    assert diff(old, new) == {}
    assert diff(old, new, with_unchanged=True) == {
        "params.yaml": {"flag": {"old": False, "new": False}}
    }


def test_diff_numeric_values_unchanged_and_changed():
    assert (
        diff(
            {"metrics.json": {"data": {"x": 0}}},
            {"metrics.json": {"data": {"x": 0.0}}},
        )
        == {}
    )
    assert diff(
        {"metrics.json": {"data": {"x": 1}}},
        {"metrics.json": {"data": {"x": 2.5}}},
    ) == {"metrics.json": {"x": {"old": 1, "new": 2.5, "diff": 1.5}}}
