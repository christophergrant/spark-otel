"""Small fake Spark objects shared by unit tests."""


class FakeConf:
    def __init__(self, values=None):
        self._values = dict(values or {})

    def get(self, key):
        if key in self._values:
            return self._values[key]
        raise KeyError(key)


class FakeStreams:
    def __init__(self):
        self.listeners = []

    def addListener(self, listener):
        self.listeners.append(listener)

    def removeListener(self, listener):
        self.listeners.remove(listener)


class FailingStreams(FakeStreams):
    def addListener(self, listener):
        raise RuntimeError("listener registration failed")


class FakeSparkSession:
    def __init__(self, conf=None, streams=None):
        self.conf = FakeConf(conf)
        self.streams = streams or FakeStreams()


class FakeTaggedSparkSession(FakeSparkSession):
    def __init__(self, conf=None, streams=None):
        super().__init__(conf=conf, streams=streams)
        self._tags = set()

    def sql(self, query, *args, **kwargs):
        return f"result:{query}"

    def addTag(self, tag):
        self._tags.add(tag)

    def removeTag(self, tag):
        self._tags.discard(tag)

    def getTags(self):
        return list(self._tags)


class RecordingSparkSession:
    def __init__(self):
        self.queries = []

    def sql(self, query):
        self.queries.append(query)
        return None
