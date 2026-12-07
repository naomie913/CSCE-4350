# Simple Key-Value Store

A Python 3 command-line database backed by an append-only `data.db` log. It
uses a linear in-memory index and replays the log on startup. Each standalone
write is flushed and synced before the command succeeds; a committed
transaction is stored as one log record.

Run from the directory where you want `data.db` created:

```sh
python3 keyvaluestore.py
```

Commands are read one per line from standard input. Quote values containing
spaces. A missing `GET` prints an empty line; missing `HGET` and members of
`MGET` print `(nil)`. `EXISTS` and `DEL` print `1` or `0`; `TTL` prints `-2`
for a missing key and `-1` for a key without expiration. `RANGE` prints sorted
keys followed by `END`; an empty start or end bound is unbounded. List range
endpoints are inclusive. `LPOP` removes and returns the first list element.
Errors are printed as `ERR ...`.

Run tests with `python3 -m unittest`.
