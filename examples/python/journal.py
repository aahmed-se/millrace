"""An append-only sink. Downstream readers may deduplicate by the first field."""
import json
import os
import sys
from millrace import SinkOperator


class Journal(SinkOperator):
    def __init__(self, path):
        super().__init__("journal")
        self.path = path

    def write(self, delivery_id, receipt):
        record = f"{delivery_id}\t{json.dumps(receipt, ensure_ascii=False)}\n".encode()
        with open(self.path, "ab") as output:
            output.write(record)
            output.flush()
            os.fsync(output.fileno())


if __name__ == "__main__":
    Journal(sys.argv[3]).serve(sys.argv[1], int(sys.argv[2]))
