"""Normalize keys and drop negative measurements before partitioning."""
import sys
from millrace import Event, serve


def normalize(event: Event) -> Event | None:
    key = event.key.strip().casefold()
    if not key or event.value < 0:
        return None
    return Event(key, event.ts, event.value)


if __name__ == "__main__":
    serve("normalize", normalize, sys.argv[1], int(sys.argv[2]))
