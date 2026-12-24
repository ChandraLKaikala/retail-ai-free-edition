"""Check completeness of bounded Databricks SDK inline statement rows."""


def checked_inline_rows(response, error, *, require_manifest=False, row_limit=None):
    manifest = getattr(response, "manifest", None)
    result = getattr(response, "result", None)
    truncated = getattr(manifest, "truncated", None)
    if (require_manifest and (manifest is None or result is None or truncated is not False)
            or (truncated is not None and truncated is not False)
            or any(getattr(result, name, None) is not None
                   for name in ("next_chunk_index", "next_chunk_internal_link", "external_links"))):
        raise RuntimeError(error)

    rows = getattr(result, "data_array", None)
    if rows is None:
        rows = []
    if not isinstance(rows, list) or any(not isinstance(row, (list, tuple)) for row in rows):
        raise RuntimeError(error)
    if row_limit is not None and len(rows) > row_limit:
        raise RuntimeError("Retention inventory exceeds its reviewed row budget")
    width = len(rows[0]) if rows else 0
    if any(len(row) != width or any(cell is not None and not isinstance(cell, str) for cell in row)
           for row in rows):
        raise RuntimeError(error)

    declared_total = getattr(manifest, "total_row_count", None)
    if require_manifest and declared_total is None:
        raise RuntimeError(error)
    counts = ((manifest, "total_row_count", (len(rows),)),
              (manifest, "total_chunk_count", (1,) if rows else (0, 1)),
              (result, "row_count", (len(rows),)), (result, "row_offset", (0,)),
              (result, "chunk_index", (0,)))
    for source, name, expected in counts:
        value = getattr(source, name, None)
        if value is not None and (type(value) is not int or value not in expected):
            raise RuntimeError(error)
    return rows
