"""Whether a multiplexing gateway serves one named profile, without listing every profile."""
from __future__ import annotations

import os

from hermes_cli import profiles
from hermes_cli.profiles_run_elsewhere import without_profiles_run_elsewhere
from hermes_constants import PROFILE_ID_RE, named_profile_is_live


def serves_profile(name: str) -> bool:
    """Whether ``name`` is among the names ``profiles.profiles_to_serve(multiplex=True)`` lists,
    decided for that one profile. The api_server asks it for every ``/p/<name>/`` request, and the
    full listing reads every profile's directory (identity, tombstone, standalone, parked and
    run-elsewhere checks each), so a request cost grew with the number of profiles. Here the
    profiles folder is listed by name only and the listing's checks run on the one entry. A folder
    that cannot be listed takes the full listing, which owns the rule for that case."""
    if name == "default":
        return bool(without_profiles_run_elsewhere([("default", profiles._get_default_hermes_home())]))
    if not PROFILE_ID_RE.match(name):
        return False
    profiles_root = profiles._get_profiles_root()
    try:
        if not profiles_root.is_dir():
            return False
        listed = name in os.listdir(profiles_root)
    except PermissionError:
        return any(served == name for served, _ in profiles.profiles_to_serve(multiplex=True))
    entry = profiles_root / name
    return (listed and named_profile_is_live(entry) and not profiles.profile_is_standalone(entry)
            and not profiles.profile_is_parked(entry) and bool(without_profiles_run_elsewhere([(name, entry)])))
