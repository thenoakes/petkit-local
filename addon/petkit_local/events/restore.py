"""Rebuilds the `device.state` values that only stored events can give back.

`Device.to_dict` leaves `state` out, so a restart empties it. Most keys return
with the next state report; a value summed from events never does. The events
themselves are in the store, so replaying them restores it without persisting
a second copy.
"""
from __future__ import annotations

import logging
import time
from collections.abc import Iterable
from typing import TYPE_CHECKING

from petkit_local.events import codes
from petkit_local.events.normalize import _accumulate_feed_totals, _as_dict

if TYPE_CHECKING:
    from petkit_local.devices.base import Device
    from petkit_local.events.store import EventStore

log = logging.getLogger(__name__)

_DAY = 24 * 60 * 60

#: The day being totalled is the device's own, so where it began is unknown. A
#: feed from the last 24 hours belongs to a day that began at most 25 hours (a
#: clock change) before it, which this window always covers.
_REPLAY_WINDOW = 2 * _DAY + 60 * 60

#: Far more feeding reports than any feeder sends in that window.
_REPLAY_LIMIT = 5000


async def restore_feed_totals(store: EventStore, devices: Iterable[Device],
                              now: float | None = None) -> int:
    """Refill `state.feedState` from the feeds already stored.

    Feeds are replayed in the order they arrived, through the same function
    that counts them live, so the totals match what they would have been had
    the add-on kept running, day rollover included.

    A feeder with no counted feed in the last 24 hours is left alone: its last
    day is over, and may only be partly inside the window.

    Run it once at start-up, before any new report can be counted.

    Returns:
        How many devices had their totals restored.
    """
    now = time.time() if now is None else now
    restored = 0
    for device in devices:
        rows = await store.query_timeline(
            device_id=device.petkit_id, start_ts=now - _REPLAY_WINDOW,
            event_kind=codes.KIND_FEEDING, limit=_REPLAY_LIMIT)
        feeds = []
        for row in reversed(rows):  # newest first
            code = codes.lookup(row.get("event_type"), device.device_type)
            if code is not None and code.role == codes.ROLE_DONE:
                feeds.append(row)
        if not feeds or feeds[-1]["ts"] < now - _DAY:
            continue
        for row in feeds:
            _accumulate_feed_totals(device, _as_dict(row.get("content_json")) or {})
        if "feedState" in device.state:
            restored += 1
    if restored:
        log.info("Restored today's feed totals for %d feeder(s)", restored)
    return restored
