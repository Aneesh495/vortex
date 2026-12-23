# Copyright (c) Vortex Systems. All rights reserved.
# Licensed under the MIT License.

import struct
import unittest
import zlib
from vortex.protocol import WireFrame, ApiKey, VortexError, Record, RecordBatch
from vortex.producer import VortexProducer, Partitioner
from vortex.consumer import ConsumerConfig, VortexConsumer, ConsumerRecord
from vortex.admin import VortexAdmin

class TestVortexPythonSdk(unittest.TestCase):
    def test_wire_frame_round_trip(self):
        payload = b"test-payload-bytes"
        frame = WireFrame(
            api_key=ApiKey.PRODUCE,
            api_version=2,
            correlation_id=101,
            client_id="vortex-py-client",
            payload=payload,
        )

        encoded = frame.encode()
        self.assertGreater(len(encoded), len(payload))

        decoded = WireFrame.decode(encoded)
        self.assertEqual(decoded.api_key, ApiKey.PRODUCE)
        self.assertEqual(decoded.api_version, 2)
        self.assertEqual(decoded.correlation_id, 101)
        self.assertEqual(decoded.client_id, "vortex-py-client")
        self.assertEqual(decoded.payload, payload)

    def test_wire_decode_rejects_inconsistent_lengths(self):
        good = WireFrame(ApiKey.PRODUCE, 2, 101, "client", b"payload").encode()

        def frame_with_body(body):
            return struct.pack(">iI", len(body) + 4, zlib.crc32(body)) + body

        for malformed in (
            good + b"extra",
            struct.pack(">i", len(good) + 10) + good[4:],
            frame_with_body(b"short"),
            frame_with_body(struct.pack(">hhih", 0, 2, 101, -1) + b"payload"),
            frame_with_body(struct.pack(">hhih", 0, 2, 101, 9) + b"abc"),
        ):
            with self.subTest(data=malformed):
                with self.assertRaises(ValueError):
                    WireFrame.decode(malformed)
        self.assertEqual(WireFrame.decode(good).payload, b"payload")
        self.assertEqual(WireFrame.decode(WireFrame(0, 2, 101, "", b"").encode()).client_id, "")

    def test_partitioner_deterministic_hash(self):
        partitioner = Partitioner()
        key = b"account-99124"
        p1 = partitioner.partition(key, 8)
        p2 = partitioner.partition(key, 8)
        p3 = partitioner.partition(key, 8)
        self.assertEqual(p1, p2)
        self.assertEqual(p2, p3)
        self.assertTrue(0 <= p1 < 8)

    def test_empty_binary_keys_stay_on_one_partition(self):
        producer = VortexProducer()
        producer.register_topic_metadata("metrics", 8)
        routed = [producer.send("metrics", b"", b"value").partition for _ in range(4)]
        self.assertEqual(routed, [routed[0]] * 4)
        self.assertEqual([producer.send("metrics", None, b"value").partition
                          for _ in range(3)], [0, 1, 2])

    def test_producer_send_and_drain(self):
        producer = VortexProducer()
        producer.register_topic_metadata("metrics", 4)

        meta1 = producer.send("metrics", b"sensor-1", b"temp=21.4")
        meta2 = producer.send_to_partition("metrics", 2, None, b"ping")

        self.assertEqual(meta1.topic, "metrics")
        self.assertTrue(0 <= meta1.partition < 4)
        self.assertEqual(meta1.offset, 0)

        self.assertEqual(meta2.topic, "metrics")
        self.assertEqual(meta2.partition, 2)

        drained = producer.drain_batches()
        self.assertGreater(len(drained), 0)
        self.assertEqual(len(producer.accumulator), 0)

    def test_offsets_continue_across_drains_per_topic_and_partition(self):
        producer = VortexProducer()
        self.assertEqual(producer.send_to_partition("metrics", 2, None, b"one").offset, 0)
        self.assertEqual(producer.send_to_partition("metrics", 2, None, b"two").offset, 1)
        self.assertEqual(producer.send_to_partition("metrics", 3, None, b"other").offset, 0)
        first = producer.drain_batches()
        self.assertEqual([struct.unpack_from(">q", batch)[0] for _, _, batch in first], [0, 0])
        self.assertEqual(producer.drain_batches(), [])

        self.assertEqual(producer.send_to_partition("metrics", 2, None, b"three").offset, 2)
        self.assertEqual(producer.send_to_partition("metrics", 3, None, b"next").offset, 1)
        self.assertEqual(producer.send_to_partition("audit", 2, None, b"separate").offset, 0)
        second = producer.drain_batches()
        self.assertEqual(
            [(topic, part, struct.unpack_from(">q", batch)[0]) for topic, part, batch in second],
            [("metrics", 2, 2), ("metrics", 3, 1), ("audit", 2, 0)],
        )

    def test_explicit_partition_rejects_invalid_values_without_buffering(self):
        producer = VortexProducer()
        producer.register_topic_metadata("metrics", 2)
        for topic, partition in (("metrics", -1), ("metrics", 2), ("unknown", -1)):
            with self.subTest(topic=topic, partition=partition):
                with self.assertRaisesRegex(ValueError, "Invalid partition"):
                    producer.send_to_partition(topic, partition, None, b"invalid")
        self.assertEqual(producer.sent_records_count, 0)
        self.assertEqual(producer.drain_batches(), [])
        self.assertEqual(producer.send_to_partition("metrics", 1, None, b"valid").offset, 0)
        self.assertEqual(producer.send_to_partition("unknown", 4, None, b"valid").offset, 0)

    def test_invalid_partition_types_and_metadata_do_not_change_offsets(self):
        producer = VortexProducer()
        producer.register_topic_metadata("metrics", 2)
        for value in (True, False, 0.5, "1", None):
            with self.subTest(partition=value), self.assertRaisesRegex(ValueError, "Invalid partition"):
                producer.send_to_partition("metrics", value, None, b"bad")
        for value in (True, False, 0, -1, 2.5, "2"):
            with self.subTest(count=value), self.assertRaisesRegex(ValueError, "partition count"):
                producer.register_topic_metadata("metrics", value)
        self.assertEqual(producer.get_partition_count("metrics"), 2)
        self.assertEqual(producer.sent_records_count, 0)
        self.assertEqual(producer.drain_batches(), [])
        self.assertEqual(producer.send_to_partition("metrics", 1, None, b"ok").offset, 0)

    def test_producer_drains_topic_names_containing_colons(self):
        producer = VortexProducer()
        producer.send_to_partition("team:updates", 2, b"k", b"v")
        producer.send_to_partition("team", 0, None, b"other")
        drained = producer.drain_batches()
        self.assertEqual([(topic, partition) for topic, partition, _ in drained],
                         [("team:updates", 2), ("team", 0)])
        self.assertTrue(all(payload for _, _, payload in drained))
        self.assertEqual(producer.drain_batches(), [])

    def test_consumer_poll_and_commit(self):
        consumer = VortexConsumer()
        tp0 = ("orders", 0)
        consumer.assign([tp0])

        r1 = ConsumerRecord(topic="orders", partition=0, offset=0, timestamp=1000, value=b"order-1")
        r2 = ConsumerRecord(topic="orders", partition=0, offset=1, timestamp=1010, value=b"order-2")
        consumer.buffer_records([r1, r2])

        polled = consumer.poll(100)
        self.assertEqual(len(polled), 2)
        self.assertEqual(polled[0].value_str(), "order-1")
        self.assertEqual(polled[1].value_str(), "order-2")

        self.assertEqual(consumer.position("orders", 0), 2)
        self.assertEqual(consumer.committed("orders", 0), -1)

        consumer.commit_sync()
        self.assertEqual(consumer.committed("orders", 0), 2)

        consumer.seek("orders", 0, 10)
        self.assertEqual(consumer.position("orders", 0), 10)

    def test_seek_abandons_already_buffered_records_only_for_that_partition(self):
        consumer = VortexConsumer()
        consumer.assign([("events", 0), ("events", 1), ("other", 0)])
        keep1 = ConsumerRecord("events", 1, 8, 0, value=b"stay")
        keep2 = ConsumerRecord("other", 0, 9, 0, value=b"stay")
        consumer.buffer_records([
            ConsumerRecord("events", 0, 3, 0, value=b"stale-old"),
            keep1,
            ConsumerRecord("events", 0, 40, 0, value=b"stale-future"),
            keep2,
        ])
        consumer.seek("events", 0, 20)
        self.assertEqual(consumer.position("events", 0), 20)
        self.assertEqual(consumer.poll(), [keep1, keep2])
        self.assertEqual(consumer.position("events", 0), 20)

        fresh = ConsumerRecord("events", 0, 20, 0, value=b"refetched")
        consumer.buffer_records([fresh])
        self.assertEqual(consumer.poll(), [fresh])
        consumer.commit_sync()
        self.assertEqual(consumer.committed("events", 0), 21)
        self.assertEqual(consumer.committed("events", 1), 9)
        self.assertEqual(consumer.committed("other", 0), 10)

    def test_invalid_seek_preserves_the_cursor_and_queued_records(self):
        consumer = VortexConsumer()
        consumer.assign([("orders", 0)])
        consumer.seek("orders", 0, 5)
        queued = ConsumerRecord(topic="orders", partition=0, offset=5, timestamp=0)
        consumer.buffer_records([queued])

        for offset in (-1, 5.5, True):
            with self.subTest(offset=offset):
                with self.assertRaisesRegex(ValueError, "offset must be a non-negative integer"):
                    consumer.seek("orders", 0, offset)
                self.assertEqual(consumer.position("orders", 0), 5)

        self.assertEqual(consumer.poll(), [queued])
        self.assertEqual(consumer.position("orders", 0), 6)

    def test_invalid_poll_limit_preserves_buffer_and_position(self):
        cfg = ConsumerConfig(max_poll_records=-1)
        consumer = VortexConsumer(cfg)
        consumer.assign([("orders", 0)])
        records = [
            ConsumerRecord(topic="orders", partition=0, offset=i, timestamp=0)
            for i in range(2)
        ]
        consumer.buffer_records(records)
        for limit in (-1, 0):
            cfg.max_poll_records = limit
            with self.subTest(limit=limit):
                with self.assertRaisesRegex(ValueError, "max_poll_records must be positive"):
                    consumer.poll()
                self.assertEqual(consumer.position("orders", 0), 0)

        cfg.max_poll_records = 1
        self.assertEqual(consumer.poll(), [records[0]])
        self.assertEqual(consumer.poll(), [records[1]])
        self.assertEqual(consumer.position("orders", 0), 2)

    def test_duplicate_records_do_not_rewind_consumer_position(self):
        consumer = VortexConsumer()
        consumer.assign([("orders", 0)])
        older = ConsumerRecord(topic="orders", partition=0, offset=3, timestamp=0)
        newer = ConsumerRecord(topic="orders", partition=0, offset=7, timestamp=0)

        consumer.buffer_records([newer, older])
        self.assertEqual(consumer.poll(), [newer, older])
        self.assertEqual(consumer.position("orders", 0), 8)

        consumer.commit_sync()
        self.assertEqual(consumer.committed("orders", 0), 8)

        consumer.seek("orders", 0, 3)
        consumer.buffer_records([older])
        consumer.poll()
        self.assertEqual(consumer.position("orders", 0), 4)

    def test_admin_rejects_nonpositive_replication_without_creating_topic(self):
        admin = VortexAdmin()
        for factor in (0, -1):
            with self.subTest(factor=factor):
                self.assertEqual(admin.create_topic("measurements", 2, factor),
                                 VortexError.CORRUPT_MESSAGE)
                self.assertIsNone(admin.describe_topic("measurements"))
        self.assertEqual(admin.create_topic("measurements", 2, 1), VortexError.NONE)

    def test_admin_create_and_describe_topic(self):
        admin = VortexAdmin()
        res1 = admin.create_topic("payments", 12, 3)
        self.assertEqual(res1, VortexError.NONE)

        res_dup = admin.create_topic("payments", 12, 3)
        self.assertEqual(res_dup, VortexError.TOPIC_ALREADY_EXISTS)

        topics = admin.list_topics()
        self.assertIn("payments", topics)

        desc = admin.describe_topic("payments")
        self.assertIsNotNone(desc)
        self.assertEqual(desc.name, "payments")
        self.assertEqual(desc.partition_count, 12)
        self.assertEqual(desc.replication_factor, 3)

        del_res = admin.delete_topic("payments")
        self.assertEqual(del_res, VortexError.NONE)
        self.assertNotIn("payments", admin.list_topics())

if __name__ == "__main__":
    unittest.main()
