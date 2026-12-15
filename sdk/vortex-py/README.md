# Vortex Python SDK

The SDK provides wire-frame and record-batch codecs plus in-memory helpers
for producing, consuming, and describing topics. These helpers do not open a
broker connection. For example, the producer returns encoded batches to the
caller, and the consumer polls records supplied via `buffer_records`.
After `consumer.seek(topic, partition, offset)`, supply fresh records for
that partition beginning at the new offset. Seeking discards records already
buffered for the old fetch of that partition; the other partitions are unchanged.

## Try a producer batch

With Python 3.10 or later, install this package from the SDK directory
(`sdk/vortex-py`) using `python3 -m pip install .`, then run:

```python
from vortex import VortexProducer

producer = VortexProducer()
producer.register_topic_metadata("metrics", 4)
producer.send("metrics", b"sensor-1", b"temp=21.4")

[(topic, partition, batch)] = producer.drain_batches()
assert topic == "metrics" and 0 <= partition < 4 and batch
```

`drain_batches` removes the accumulated records and returns tuples of
`(topic, partition, encoded_batch)`. Offsets advance independently for each topic and partition for the lifetime
of this producer, including across drains. They are local sequence numbers,
not offsets assigned by a broker. The caller handles network transport.
To run the SDK tests from the source directory, use
`python3 -m unittest discover -s tests`.
