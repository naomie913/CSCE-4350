# EUID: nls0161
import tempfile
import unittest
from pathlib import Path

from keyvaluestore import KeyValueStore


class KeyValueStoreTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.path = str(Path(self.directory.name) / "data.db")
        self.store = KeyValueStore(self.path)

    def tearDown(self):
        self.directory.cleanup()

    def run_command(self, command):
        return self.store.execute(command)[0]

    def test_set_get_and_replay_last_write_wins(self):
        self.assertEqual(self.run_command("SET greeting hello"), ["OK"])
        self.run_command('SET greeting "hello again"')
        self.assertEqual(self.run_command("GET greeting"), ["hello again"])
        self.assertEqual(self.run_command("GET missing"), [""])

        reopened = KeyValueStore(self.path)
        self.assertEqual(reopened.execute("GET greeting")[0], ["hello again"])

    def test_replay_discards_a_torn_final_record(self):
        self.run_command("SET durable value")
        with open(self.path, "ab") as log:
            log.write(b'["SET","partial"')

        reopened = KeyValueStore(self.path)
        self.assertEqual(reopened.execute("GET durable")[0], ["value"])
        reopened.execute("SET later ok")
        self.assertEqual(KeyValueStore(self.path).execute("GET later")[0], ["ok"])

    def test_multi_operations_hashes_lists_and_counters(self):
        self.run_command("MSET a 1 b 2")
        self.assertEqual(self.run_command("MGET a b missing"), ["1", "2", "(nil)"])
        self.run_command("HSET profile name Ada")
        self.assertEqual(self.run_command("HGET profile name"), ["Ada"])
        self.run_command("LPUSH queue first")
        self.run_command("RPUSH queue last")
        self.assertEqual(self.run_command("LRANGE queue 0 -1"), ["first", "last"])
        self.assertEqual(self.run_command("INCR count"), ["1"])
        self.assertEqual(self.run_command("DECR count"), ["0"])

    def test_transactions_abort_and_commit(self):
        self.run_command("SET stable yes")
        self.run_command("BEGIN")
        self.run_command("SET stable no")
        self.run_command("ABORT")
        self.assertEqual(self.run_command("GET stable"), ["yes"])

        self.run_command("BEGIN")
        self.run_command("SET committed value")
        self.run_command("COMMIT")
        reopened = KeyValueStore(self.path)
        self.assertEqual(reopened.execute("GET committed")[0], ["value"])

    def test_expiration_range_delete_and_flush(self):
        self.run_command("MSET apple red apricot orange banana yellow")
        self.assertEqual(
            self.run_command("RANGE a c"),
            ["apple", "apricot", "banana", "END"],
        )
        self.assertEqual(self.run_command("EXPIRE apple 0"), ["1"])
        self.assertEqual(self.run_command("GET apple"), [""])
        self.assertEqual(self.run_command("DEL banana"), ["1"])
        self.run_command("FLUSHDB")
        self.assertEqual(self.run_command("EXISTS apricot"), ["0"])


if __name__ == "__main__":
    unittest.main()
