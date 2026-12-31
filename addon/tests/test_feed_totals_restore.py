"""Today's feed totals survive a restart: they are replayed from stored events."""
import json

import pytest

from petkit_local.devices.base import Device
from petkit_local.events import normalize
from petkit_local.events.restore import restore_feed_totals
from petkit_local.events.store import EventStore

NOW = 1_800_000_000.0
HOUR = 3600.0


@pytest.fixture
async def store(tmp_path):
    store = EventStore(tmp_path / "petkit.db")
    await store.connect()
    yield store
    await store.close()


async def _add(store, device, hours_ago, content, event_type="feed_over"):
    ts = NOW - hours_ago * HOUR
    await store.upsert_event({
        "event_uid": f"{device.petkit_id}:{ts}:{event_type}",
        "device_id": device.petkit_id, "device_type": device.device_type,
        "event_type": event_type,
        "event_kind": normalize.classify_event_kind(event_type, content, device.device_type),
        "ts": ts, "content_json": json.dumps(content),
    })


async def test_the_days_feeds_are_counted_again_after_a_restart(store):
    d4 = Device(device_type="d4", petkit_id=1)
    d4sh = Device(device_type="d4sh", petkit_id=2)
    # "2" is how the same report is named over HTTP.
    await _add(store, d4, 9, {"day": 20270115, "real_amount": 20}, event_type="2")
    await _add(store, d4, 4, {"day": 20270115, "real_amount": 10})
    await _add(store, d4sh, 3, {"day": 20270115, "real_amount1": 3, "real_amount2": 12})

    assert await restore_feed_totals(store, [d4, d4sh], NOW) == 2
    assert d4.state["feedState"] == {"day": 20270115, "times": 2, "realAmountTotal": 30}
    assert d4sh.state["feedState"] == {"day": 20270115, "times": 1, "realAmountTotal": 15}

    # The next live feed carries on from there.
    normalize.apply_derived_state(d4, "2", {"day": 20270115, "real_amount": 10})
    assert d4.state["feedState"] == {"day": 20270115, "times": 3, "realAmountTotal": 40}


async def test_only_the_devices_latest_day_is_restored(store):
    dev = Device(device_type="d4", petkit_id=1)
    await _add(store, dev, 20, {"day": 20270114, "real_amount": 20})
    await _add(store, dev, 2, {"day": 20270115, "real_amount": 10})

    await restore_feed_totals(store, [dev], NOW)
    assert dev.state["feedState"] == {"day": 20270115, "times": 1, "realAmountTotal": 10}


async def test_other_reports_and_empty_feeds_are_not_counted(store):
    dev = Device(device_type="d4", petkit_id=1)
    await _add(store, dev, 3, {"day": 20270115, "real_amount": 10}, event_type="feed_start")
    await _add(store, dev, 2, {"day": 20270115, "real_amount": 0, "err_code": 8})

    assert await restore_feed_totals(store, [dev], NOW) == 0
    assert "feedState" not in dev.state


async def test_a_feeder_idle_for_a_day_gets_nothing(store):
    dev = Device(device_type="d4", petkit_id=1)
    await _add(store, dev, 30, {"day": 20270114, "real_amount": 10})

    assert await restore_feed_totals(store, [dev], NOW) == 0
    assert "feedState" not in dev.state


async def test_a_day_that_began_before_the_last_24_hours_is_whole(store):
    """A feed 23 hours ago can close a day that began 23 hours before it."""
    dev = Device(device_type="d4", petkit_id=1)
    await _add(store, dev, 46, {"day": 20270114, "real_amount": 20})
    await _add(store, dev, 23, {"day": 20270114, "real_amount": 10})

    await restore_feed_totals(store, [dev], NOW)
    assert dev.state["feedState"] == {"day": 20270114, "times": 2, "realAmountTotal": 30}
