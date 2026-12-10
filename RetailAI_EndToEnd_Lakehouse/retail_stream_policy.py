"""Read the committed Spark text file-source checkpoint for maintenance."""

import json
from pathlib import PurePosixPath
from urllib.parse import unquote, urlsplit


def checkpoint_lines(content):
    lines = content.splitlines()
    if not lines or lines[0] != "v1":
        raise ValueError("Unsupported Spark checkpoint log version.")
    return lines[1:]


def committed_source_offset(content):
    lines = checkpoint_lines(content)
    if len(lines) != 2:
        raise ValueError("Expected exactly one file-source offset.")
    offset = json.loads(lines[1]).get("logOffset")
    if type(offset) is not int or offset < 0:
        raise ValueError("No committed file-source offset is available.")
    return offset


def processed_landing_files(committed_offset, log_names, read_log, *, expected_parent=None):
    if type(committed_offset) is not int or committed_offset < 0:
        raise ValueError("Invalid committed source offset.")
    numeric, compacted = {}, {}
    for name in log_names:
        stem = name[:-8] if name.endswith(".compact") else name
        if not stem.isascii() or not stem.isdecimal():
            continue
        index = int(stem)
        target = compacted if name.endswith(".compact") else numeric
        if index in target:
            raise ValueError("Ambiguous checkpoint source log identity.")
        target[index] = name
    last_compaction = max((offset for offset in compacted if offset <= committed_offset), default=-1)
    required = []
    if last_compaction >= 0:
        required.append(compacted[last_compaction])
    if len(required) + committed_offset - last_compaction > 10000:
        raise ValueError("Checkpoint inspection exceeds the bounded source-log budget.")
    for offset in range(last_compaction + 1, committed_offset + 1):
        if offset not in numeric:
            raise ValueError("A required committed source log is unavailable.")
        required.append(numeric[offset])
    processed = {}
    for log_name in required:
        for line in checkpoint_lines(read_log(log_name)):
            entry = json.loads(line)
            if type(entry.get("batchId")) is not int or not 0 <= entry["batchId"] <= committed_offset:
                raise ValueError("Checkpoint contains an uncommitted or invalid source entry.")
            path = entry.get("path")
            if not isinstance(path, str) or not path:
                raise ValueError("Checkpoint source entry is missing its path.")
            normalized = unquote(urlsplit(path).path)
            if expected_parent is not None:
                expected = PurePosixPath(expected_parent)
                actual = PurePosixPath(normalized)
                if actual.parent != expected or any(part == ".." for part in actual.parts):
                    raise ValueError("Checkpoint receipt refers outside the expected landing directory.")
            filename = PurePosixPath(normalized).name
            if not filename or filename in {".", ".."} or normalized.endswith("/"):
                raise ValueError("Checkpoint entry has no file basename.")
            if filename in processed and processed[filename] != normalized:
                raise ValueError("Ambiguous landing filename in checkpoint history.")
            processed[filename] = normalized
    return set(processed)


def landing_backlog(landed, processed):
    data_files = {name for name in landed if not name.startswith(("_", "."))}
    return data_files - processed
