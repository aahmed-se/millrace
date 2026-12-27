"""Region/store/discount-percent encoded in key, gross cents in value."""
import sys
from millrace import Event, FilterOperator, KeyByOperator, MapOperator, Pipeline


class Standardize(MapOperator):
    def map(self, event: Event) -> Event | None:
        parts = [v.strip().lower() for v in event.key.split("/")]
        if len(parts) != 3 or not all(parts) or not parts[2].isdecimal():
            return None
        return Event("/".join(parts), event.ts, event.value)


class ValidOrder(FilterOperator):
    def keep(self, event: Event) -> bool:
        return 0 < event.value <= 10_000_000 and 0 <= int(event.key.split("/")[2]) <= 100


class ApplyDiscount(MapOperator):
    def map(self, event: Event) -> Event:
        pct = int(event.key.split("/")[2])
        return Event(event.key, event.ts, (event.value * (100 - pct) + 50) // 100)


class ByRegion(KeyByOperator):
    def key(self, event: Event) -> str:
        return event.key.split("/")[0]


pipeline = (Pipeline("checkout-revenue")
            .then(Standardize("standardize"), ValidOrder("valid-order"),
                  ApplyDiscount("net-cents"), ByRegion("by-region"))
            .window(5000, shards=8))


if __name__ == "__main__":
    if sys.argv[1].startswith("--journal="):
        from journal import Journal
        pipeline.to(Journal(sys.argv[1].split("=", 1)[1])).host(sys.argv[2:])
    else:
        pipeline.host(sys.argv[2:], dict(name="journal", replicas=[sys.argv[1]], runtime="Python", kind="sink"))
