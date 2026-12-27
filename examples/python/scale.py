import sys
from millrace import Event, MapOperator


class Scale(MapOperator):
    def map(self, event):
        return Event(event.key, event.ts, event.value * 10)


if __name__ == "__main__":
    Scale("scale").serve(sys.argv[1], int(sys.argv[2]))
