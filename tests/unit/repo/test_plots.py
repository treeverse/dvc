from dvc.repo.plots import _load_sv


def test_load_sv_without_header_uses_delimiter() -> None:
    content = "0\t0.9\n1\t0.5\n2\t0.3\n"

    assert _load_sv(content, delimiter="\t", header=False) == [
        {"0": "0", "1": "0.9"},
        {"0": "1", "1": "0.5"},
        {"0": "2", "1": "0.3"},
    ]
