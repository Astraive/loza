class MemorySink:
    def __init__(self) -> None:
        self.events: list[str] = []

    def write(self, encoded: str) -> None:
        self.events.append(encoded)

    def write_with_timeout(self, encoded: str, timeout: float) -> None:
        self.write(encoded)

    def write_batch_with_timeout(self, encoded_events: list[str], timeout: float) -> None:
        self.events.extend(encoded_events)

    def flush(self) -> None:
        return None

    def flush_with_timeout(self, timeout: float) -> None:
        self.flush()

    def close(self) -> None:
        return None

    def close_with_timeout(self, timeout: float) -> None:
        self.close()
