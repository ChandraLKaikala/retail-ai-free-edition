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


def processed_landing_files(committed_offset, log_names, read_log):
    numeric = {int(name): name for name in log_names if name.isdecimal()}
    compacted = {int(name[:-8]): name for name in log_names
                 if name.endswith(".compact") and name[:-8].isdecimal()}
    last_compaction = max((offset for offset in compacted if offset <= committed_offset), default=-1)
    required = []
    if last_compaction >= 0:
        required.append(compacted[last_compaction])
    for offset in range(last_compaction + 1, committed_offset + 1):
        if offset not in numeric:
            raise ValueError("A required committed source log is unavailable.")
        required.append(numeric[offset])
    processed = set()
    for log_name in required:
        for line in checkpoint_lines(read_log(log_name)):
            entry = json.loads(line)
            if type(entry.get("batchId")) is not int or entry["batchId"] > committed_offset:
                raise ValueError("Checkpoint contains an uncommitted or invalid source entry.")
            path = entry.get("path")
            if not isinstance(path, str) or not path:
                raise ValueError("Checkpoint source entry is missing its path.")
            processed.add(PurePosixPath(unquote(urlsplit(path).path)).name)
    return processed


def landing_backlog(landed, processed):
    data_files = {name for name in landed if not name.startswith(("_", "."))}
    return data_files - processed
