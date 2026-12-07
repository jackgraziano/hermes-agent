"""Under multiplexing, a client-chosen session id (``X-Hermes-Session-Id`` on /v1/chat/completions) must never make a
turn bound to one profile adopt another profile's session: ``_owner_key_for_session_id`` used to return the first key
with that id from the process-wide session index, so profile B naming an id profile A had used read A's history."""
from types import SimpleNamespace

from gateway.session import SessionStore
from hermes_constants import reset_hermes_home_override, set_hermes_home_override

KEY_A = "agent:p_a:api_server:dm:shared"


def _store(multiplex=True):
    store = SessionStore.__new__(SessionStore)
    store.config = SimpleNamespace(multiplex_profiles=multiplex)
    store._entries = {KEY_A: SimpleNamespace(session_id="shared", session_key=KEY_A)}
    store._session_owner_hints = {"hinted": KEY_A}
    return store


def _bound(home, fn):
    token = set_hermes_home_override(home)
    try:
        return fn()
    finally:
        reset_hermes_home_override(token)


def test_a_turn_bound_to_another_profile_does_not_adopt_the_session(tmp_path):
    store = _store()
    b_home = tmp_path / "profiles" / "p_b"
    assert _bound(b_home, lambda: store._owner_key_for_session_id("shared")) is None
    assert _bound(b_home, lambda: store._owner_key_for_session_id("hinted")) is None


def test_the_owning_profile_and_unscoped_work_still_find_it(tmp_path):
    store = _store()
    a_home = tmp_path / "profiles" / "p_a"
    assert _bound(a_home, lambda: store._owner_key_for_session_id("shared")) == KEY_A
    assert store._owner_key_for_session_id("shared") == KEY_A          # background work: no profile bound
    assert store._owner_key_for_session_id("hinted") == KEY_A


def test_single_profile_gateways_are_unchanged(tmp_path):
    store = _store(multiplex=False)
    assert _bound(tmp_path / "profiles" / "p_b", lambda: store._owner_key_for_session_id("shared")) == KEY_A
