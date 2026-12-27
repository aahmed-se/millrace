"""Normalize keys and drop negative measurements before partitioning."""
from millrace import Event, MapOperator


class Normalize(MapOperator):
    def map(self, event: Event) -> Event | None:
        key = event.key.strip().casefold()
        if not key or event.value < 0:
            return None
        return Event(key, event.ts, event.value)
