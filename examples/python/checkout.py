"""Region/store/discount-percent encoded in key, gross cents in value."""
from millrace import Event, FilterOperator, KeyByOperator, MapOperator, Pipeline, StatefulPipeline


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


def checkout() -> Pipeline:
    return (StatefulPipeline("checkout-revenue")
            .then(Standardize("standardize")).named("Clean orders").output("orders.clean")
            .then(ValidOrder("valid-order")).named("Valid order").output("orders.valid")
            .then(ApplyDiscount("net-cents")).named("Net cents").output("orders.net")
            .then(ByRegion("by-region")).named("By region").output("orders.regional")
            .window(5000, shards=8).named("Revenue").output("revenue.5s"))
