from dvc.cli import parse_args
from dvc.commands.commit import CmdCommit


def test_commit(dvc, mocker):
    cli_args = parse_args(["commit", "foo.dvc", "--force", "--allow-missing"])
    assert cli_args.func == CmdCommit

    cmd = cli_args.func(cli_args)
    m = mocker.patch("dvc.repo.Repo.commit")

    assert cmd.run() == 0
    m.assert_called_once_with(
        "foo.dvc",
        with_deps=False,
        recursive=False,
        force=True,
        allow_missing=True,
        relink=True,
    )
