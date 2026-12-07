#!/usr/bin/env python3
# EUID: nls0161
"""Persistent append-only key-value store with a linear in-memory index."""

import copy
import json
import os
import shlex
import sys
import time
from dataclasses import dataclass
from typing import Any


@dataclass
class Entry:
    key: str
    kind: str
    value: Any
    expires_at: float | None = None


class KeyValueStore:
    def __init__(self, path: str = "data.db") -> None:
        self.path = path
        self.entries: list[Entry] = []
        self.snapshot: list[Entry] | None = None
        self.pending: list[list[Any]] = []
        self._replay()

    def _index(self, key: str) -> int:
        return next((i for i, entry in enumerate(self.entries) if entry.key == key), -1)

    def _get(self, key: str) -> Entry | None:
        index = self._index(key)
        if index < 0:
            return None
        entry = self.entries[index]
        if entry.expires_at is not None and entry.expires_at <= time.time():
            del self.entries[index]
            return None
        return entry

    def _append(self, record: list[Any]) -> None:
        with open(self.path, "a", encoding="utf-8") as log:
            log.write(json.dumps(record, separators=(",", ":")) + "\n")
            log.flush()
            os.fsync(log.fileno())

    def _replay(self) -> None:
        try:
            with open(self.path, "rb") as log:
                tail = None
                for number, line in enumerate(log, 1):
                    if not line.endswith(b"\n"):
                        tail = log.tell() - len(line)
                        break
                    try:
                        record = json.loads(line.decode("utf-8"))
                        if record[0] == "TX":
                            for operation in record[1]:
                                self._apply(operation)
                        else:
                            self._apply(record)
                    except (
                        IndexError,
                        TypeError,
                        ValueError,
                        json.JSONDecodeError,
                    ) as error:
                        raise ValueError(
                            f"invalid log record at line {number}: {error}"
                        ) from error
        except FileNotFoundError:
            return
        if tail is not None:
            with open(self.path, "r+b") as log:
                log.truncate(tail)

    def _set(self, key: str, kind: str, value: Any) -> None:
        entry = Entry(key, kind, value)
        index = self._index(key)
        if index < 0:
            self.entries.append(entry)
        else:
            self.entries[index] = entry

    def _apply(self, operation: list[Any]) -> None:
        name, *args = operation
        if name == "SET":
            self._set(args[0], "string", args[1])
        elif name == "DEL":
            index = self._index(args[0])
            if index >= 0:
                del self.entries[index]
        elif name == "FLUSHDB":
            self.entries.clear()
        elif name == "EXPIRE":
            entry = self._get(args[0])
            if entry:
                entry.expires_at = float(args[1])
        elif name == "HSET":
            entry = self._get(args[0])
            if entry is None:
                entry = Entry(args[0], "hash", [])
                self.entries.append(entry)
            for field in entry.value:
                if field[0] == args[1]:
                    field[1] = args[2]
                    break
            else:
                entry.value.append([args[1], args[2]])
        elif name in ("LPUSH", "RPUSH"):
            entry = self._get(args[0])
            if entry is None:
                entry = Entry(args[0], "list", [])
                self.entries.append(entry)
            if name == "LPUSH":
                entry.value.insert(0, args[1])
            else:
                entry.value.append(args[1])
        elif name == "LPOP":
            entry = self._get(args[0])
            if entry and entry.value:
                entry.value.pop(0)
                if not entry.value:
                    del self.entries[self._index(args[0])]
        else:
            raise ValueError(f"unknown database operation: {name}")

    def _write(self, operation: list[Any]) -> None:
        if self.snapshot is None:
            self._append(operation)
        else:
            self.pending.append(operation)
        self._apply(operation)

    @staticmethod
    def _check(args: list[str], minimum: int, maximum: int | None = None) -> None:
        if len(args) < minimum or (maximum is not None and len(args) > maximum):
            raise ValueError("wrong number of arguments")

    def execute(self, line: str) -> tuple[list[str], bool]:
        parts = shlex.split(line)
        if not parts:
            return [], False
        command, *args = parts
        command = command.upper()

        if command == "EXIT":
            self._check(args, 0, 0)
            return [], True
        if command == "BEGIN":
            self._check(args, 0, 0)
            if self.snapshot is not None:
                raise ValueError("transaction already active")
            self.snapshot = copy.deepcopy(self.entries)
            self.pending = []
            return ["OK"], False
        if command == "COMMIT":
            self._check(args, 0, 0)
            if self.snapshot is None:
                raise ValueError("no active transaction")
            try:
                if self.pending:
                    self._append(["TX", self.pending])
            except OSError:
                self.entries = self.snapshot
                self.snapshot = None
                self.pending = []
                raise
            self.snapshot, self.pending = None, []
            return ["OK"], False
        if command == "ABORT":
            self._check(args, 0, 0)
            if self.snapshot is None:
                raise ValueError("no active transaction")
            self.entries, self.snapshot, self.pending = self.snapshot, None, []
            return ["OK"], False

        if command == "SET":
            self._check(args, 2)
            self._write(["SET", args[0], " ".join(args[1:])])
            return ["OK"], False
        if command == "GET":
            self._check(args, 1, 1)
            entry = self._get(args[0])
            if entry is None:
                return [""], False
            if entry.kind != "string":
                raise ValueError(f"{args[0]} is not a string")
            return [entry.value], False
        if command == "DEL":
            self._check(args, 1, 1)
            exists = self._get(args[0]) is not None
            if exists:
                self._write(["DEL", args[0]])
            return ["1" if exists else "0"], False
        if command == "EXISTS":
            self._check(args, 1, 1)
            return ["1" if self._get(args[0]) else "0"], False
        if command == "MSET":
            self._check(args, 2)
            if len(args) % 2:
                raise ValueError("MSET requires key/value pairs")
            for i in range(0, len(args), 2):
                self._write(["SET", args[i], args[i + 1]])
            return ["OK"], False
        if command == "MGET":
            self._check(args, 1)
            return [
                (entry.value if entry and entry.kind == "string" else "(nil)")
                for key in args
                for entry in [self._get(key)]
            ], False

        if command == "EXPIRE":
            self._check(args, 2, 2)
            seconds = int(args[1])
            if seconds < 0:
                raise ValueError("expiration must not be negative")
            if self._get(args[0]) is None:
                return ["0"], False
            self._write(["EXPIRE", args[0], time.time() + seconds])
            return ["1"], False
        if command == "TTL":
            self._check(args, 1, 1)
            entry = self._get(args[0])
            if entry is None:
                return ["-2"], False
            if entry.expires_at is None:
                return ["-1"], False
            return [str(max(0, int(entry.expires_at - time.time())))], False
        if command == "RANGE":
            self._check(args, 2, 2)
            keys = sorted(
                entry.key
                for entry in self.entries[:]
                if (not args[0] or args[0] <= entry.key)
                and (not args[1] or entry.key <= args[1])
                and self._get(entry.key) is not None
            )
            return keys + ["END"], False

        if command == "HSET":
            self._check(args, 3)
            entry = self._get(args[0])
            if entry is not None and entry.kind != "hash":
                raise ValueError(f"{args[0]} is not a hash")
            exists = entry is not None and any(f[0] == args[1] for f in entry.value)
            self._write(["HSET", args[0], args[1], " ".join(args[2:])])
            return ["0" if exists else "1"], False
        if command == "HGET":
            self._check(args, 2, 2)
            entry = self._get(args[0])
            if entry is None:
                return ["(nil)"], False
            if entry.kind != "hash":
                raise ValueError(f"{args[0]} is not a hash")
            return [
                next((f[1] for f in entry.value if f[0] == args[1]), "(nil)")
            ], False
        if command == "HGETALL":
            self._check(args, 1, 1)
            entry = self._get(args[0])
            if entry is None:
                return [], False
            if entry.kind != "hash":
                raise ValueError(f"{args[0]} is not a hash")
            return [f"{field} {value}" for field, value in entry.value], False

        if command in ("LPUSH", "RPUSH"):
            self._check(args, 2)
            entry = self._get(args[0])
            if entry is not None and entry.kind != "list":
                raise ValueError(f"{args[0]} is not a list")
            self._write([command, args[0], " ".join(args[1:])])
            return [str(len(self._get(args[0]).value))], False
        if command == "LRANGE":
            self._check(args, 3, 3)
            entry = self._get(args[0])
            if entry is None:
                return [], False
            if entry.kind != "list":
                raise ValueError(f"{args[0]} is not a list")
            start, stop, size = int(args[1]), int(args[2]), len(entry.value)
            start = max(0, start + size) if start < 0 else start
            stop = stop + size if stop < 0 else stop
            return (entry.value[start : stop + 1] if stop >= start else []), False
        if command == "LPOP":
            self._check(args, 1, 1)
            entry = self._get(args[0])
            if entry is None:
                return ["(nil)"], False
            if entry.kind != "list":
                raise ValueError(f"{args[0]} is not a list")
            value = entry.value[0]
            self._write(["LPOP", args[0]])
            return [value], False
        if command in ("INCR", "DECR"):
            self._check(args, 1, 1)
            entry = self._get(args[0])
            if entry is not None and entry.kind != "string":
                raise ValueError(f"{args[0]} is not a number")
            value = int(entry.value) if entry else 0
            value += 1 if command == "INCR" else -1
            self._write(["SET", args[0], str(value)])
            return [str(value)], False
        if command == "FLUSHDB":
            self._check(args, 0, 0)
            self._write(["FLUSHDB"])
            return ["OK"], False
        raise ValueError(f"unknown command: {command}")


def main() -> int:
    try:
        store = KeyValueStore()
    except (OSError, ValueError) as error:
        print(f"database error: {error}", file=sys.stderr)
        return 1
    for line in sys.stdin:
        try:
            output, done = store.execute(line)
            for value in output:
                print(value, flush=True)
            if done:
                break
        except (ValueError, OSError, shlex.Error) as error:
            print(f"ERR {error}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
