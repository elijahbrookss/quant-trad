"""A position has one canonical spelling, independent of any physical layout."""
import pytest

from market_data.book_segments import event_id, parse_event_id


def test_book_positions_have_an_injective_fixed_width_namespace():
    session = "mss_" + "a5"*16
    positions = [(session, 0, 1, 0), (session, 0, 1, 1), (session, 1, 1, 0),
                 (session, 2**31-1, 2**63-1, 2**31-1)]
    identifiers = {event_id(*p) for p in positions}
    assert {parse_event_id(key) for key in identifiers} == set(positions)
    assert all(len(key) == 48 for key in identifiers)
    # Non-zero padding bits would otherwise decode to the same bytes.
    first = event_id(*positions[0])
    assert first.endswith("A")
    with pytest.raises(ValueError, match="noncanonical"):
        parse_event_id(first[:-1] + "B")
    for args in [(0, 0, 0), (0, 1, -1), (True, 1, 0), (0, 2**63, 0), (2**31, 1, 0), (0, 1, 2**31)]:
        with pytest.raises(ValueError, match="position_invalid"):
            event_id(session, *args)
