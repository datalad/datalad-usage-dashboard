"""Tests for generating the project README and per-host tables."""

from pathlib import Path

import pytest

from find_datalad_repos.github import GitHubRepo
from find_datalad_repos.gin import GINRepo
from find_datalad_repos.osf import OSFRepo
from find_datalad_repos.readmes import mkreadmes
from find_datalad_repos.record import RepoRecord
from find_datalad_repos.util import Status


def test_mkreadmes_writes_summary_and_repository_tables(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    record = RepoRecord(
        github=[
            GitHubRepo(
                id=1,
                name="datalad/active",
                url="https://github.com/datalad/active",
                stars=3,
                dataset=True,
                run=False,
                container_run=False,
                status=Status.ACTIVE,
            ),
            GitHubRepo(
                id=2,
                name="datalad/gone",
                url="https://github.com/datalad/gone",
                stars=0,
                dataset=False,
                run=False,
                container_run=False,
                status=Status.GONE,
            ),
        ],
        gin=[
            GINRepo(
                id=3,
                name="group/sample",
                url="https://gin.g-node.org/group/sample",
                stars=2,
                status=Status.ACTIVE,
            )
        ],
        osf=[
            OSFRepo(
                id="abcde",
                name="Example OSF dataset",
                url="https://osf.io/abcde/",
                status=Status.ACTIVE,
            )
        ],
    )

    mkreadmes(record)

    readme = Path("README.md").read_text()
    assert "[GitHub](#github)" in readme
    assert "[datalad/*](https://github.com/datalad)" in readme
    assert "[OSF](#osf)" in readme
    assert "[Example OSF dataset](https://osf.io/abcde/)" in readme
    assert "[GIN](#gin)" in readme
    assert "[group/sample](https://gin.g-node.org/group/sample)" in readme
    assert "[2](#in-the-wild) in the wild" in readme
    assert "[1](#active) active" in readme
    assert (Path("READMEs") / "datalad.md").is_file()
    assert (Path("READMEs") / "gin").is_dir()
    assert (Path("READMEs") / "hub-datalad-org").is_dir()
    assert (Path("READMEs") / "atris").is_dir()


def test_mkreadmes_with_empty_record(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)

    mkreadmes(RepoRecord())

    readme = Path("README.md").read_text()
    assert "[0](#in-the-wild) in the wild" in readme
    assert "No repositories found!" in readme
