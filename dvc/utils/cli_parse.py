from collections import defaultdict
from collections.abc import Iterable


def parse_params(path_params: Iterable[str]) -> list[dict[str, list[str]]]:
    """Normalizes the shape of params from the CLI to dict."""
    from dvc.dependency.param import ParamsDependency

    ret: dict[str, list[str]] = defaultdict(list)
    for path_param in path_params:
        path, _, params_str = path_param.rpartition(":")
        # remove empty strings from params, on condition such as `-p "file1:"`
        params = filter(bool, params_str.split(","))
        if not path:
            path = ParamsDependency.DEFAULT_PARAMS_FILE
        ret[path].extend(params)
    return [{path: params} for path, params in ret.items()]


def to_path_overrides(path_params: Iterable[str]) -> dict[str, list[str]]:
    """Group overrides by path"""
    from dvc.dependency.param import ParamsDependency

    path_overrides = defaultdict(list)
    for path_param in path_params:
        path_and_name = path_param.partition("=")[0]
        # Skip the drive-letter colon in Windows absolute paths
        # (e.g. "C:\params.yaml:foo=1") when looking for the
        # "<filename>:<override>" separator.
        start = (
            2
            if len(path_and_name) > 2
            and path_and_name[0].isalpha()
            and path_and_name[1] == ":"
            and path_and_name[2] in "\\/"
            else 0
        )
        sep = path_and_name.find(":", start)
        if sep == -1:
            override = path_param
            path = ParamsDependency.DEFAULT_PARAMS_FILE
        else:
            path, override = path_param[:sep], path_param[sep + 1 :]

        path_overrides[path].append(override)

    return dict(path_overrides)
