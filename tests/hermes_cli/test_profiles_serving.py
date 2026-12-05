"""``serves_profile(name)`` answers exactly the multiplex roster's membership for one name."""

from pathlib import Path

import pytest

from hermes_cli import profiles
from hermes_cli.profiles import create_profile, get_profile_dir, profiles_to_serve
from hermes_cli.profiles_run_elsewhere import mark_profile_run_elsewhere
from hermes_cli.profiles_serving import serves_profile
from hermes_constants import profile_tombstone_path


@pytest.fixture()
def profile_env(tmp_path, monkeypatch):
    """``Path.home()`` and ``HERMES_HOME`` point into tmp_path (profiles root: tmp_path/.hermes/profiles)."""
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    default_home = tmp_path / ".hermes"
    default_home.mkdir(exist_ok=True)
    monkeypatch.setenv("HERMES_HOME", str(default_home))
    return tmp_path


def test_serves_profile_answers_what_the_roster_lists(profile_env):
    """For every kind of directory under profiles/ and for names that are not there."""
    for name in ("live", "solo", "parked", "elsewhere", "tombstoned"):
        create_profile(name, no_alias=True)
    (get_profile_dir("solo") / "config.yaml").write_text("gateway:\n  standalone: true\n", encoding="utf-8")
    profiles.parked_marker_path(get_profile_dir("parked")).write_text("", encoding="utf-8")
    mark_profile_run_elsewhere("elsewhere", "sandbox-plugin")
    tombstone = profile_tombstone_path(get_profile_dir("tombstoned"))
    tombstone.parent.mkdir(parents=True, exist_ok=True)
    tombstone.mkdir()
    (profiles._get_profiles_root() / "shell").mkdir()  # no identity marker: not a profile
    (profiles._get_profiles_root() / "Upper").mkdir()  # not a profile id
    (profiles._get_profiles_root() / "Upper" / "config.yaml").write_text("{}\n", encoding="utf-8")

    served = {name for name, _ in profiles_to_serve(multiplex=True)}
    assert served == {"default", "live"}
    for name in ("default", "live", "solo", "parked", "elsewhere", "tombstoned", "shell", "Upper",
                 "upper", "missing", ".deleted"):
        assert serves_profile(name) is (name in served), name

    mark_profile_run_elsewhere("default", "sandbox-plugin")
    assert serves_profile("default") is False
    assert "default" not in {name for name, _ in profiles_to_serve(multiplex=True)}
