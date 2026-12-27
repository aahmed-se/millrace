from millrace import Event, MapOperator


class Scale(MapOperator):
    def map(self, event):
        return Event(event.key, event.ts, event.value * 10)
