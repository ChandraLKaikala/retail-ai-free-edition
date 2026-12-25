"""Check completeness of bounded Databricks SDK inline statement rows."""


def checked_inline_rows(response, error, *, require_manifest=False, row_limit=None):
    manifest = getattr(response, "manifest", None)
    result = getattr(response, "result", None)
    # The Databricks SDK materializes absent repeated fields as [].
    links = getattr(result, "external_links", None)
    if links is not None and (not isinstance(links, list) or links):
        raise RuntimeError(error)
    truncated = getattr(manifest, "truncated", None)
    if (require_manifest and (manifest is None or result is None or truncated is not False)
            or (truncated is not None and truncated is not False)
            or any(getattr(result, name, None) is not None
                   for name in ("next_chunk_index", "next_chunk_internal_link"))):
        raise RuntimeError(error)

    rows = getattr(result, "data_array", None)
    if rows is None:
        rows = []
    if not isinstance(rows, list) or any(not isinstance(row, (list, tuple)) for row in rows):
        raise RuntimeError(error)
    if row_limit is not None and len(rows) > row_limit:
        raise RuntimeError("Retention inventory exceeds its reviewed row budget")
    width = len(rows[0]) if rows else 0
    if any(not row or len(row) != width or any(cell is not None and not isinstance(cell, str) for cell in row)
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

    result_format = getattr(manifest, "format", None)
    if result_format is not None and getattr(result_format, "value", result_format) != "JSON_ARRAY":
        raise RuntimeError(error)
    schema = getattr(manifest, "schema", None)
    if schema is not None:
        size = getattr(schema, "column_count", None)
        if type(size) is not int or size < 0 or (rows and size != width):
            raise RuntimeError(error)
        columns = getattr(schema, "columns", None)
        if columns is not None:
            if not isinstance(columns, list) or len(columns) != size:
                raise RuntimeError(error)
            for index, column in enumerate(columns):
                position = getattr(column, "position", None)
                if column is None or (position is not None and (type(position) is not int or position != index)):
                    raise RuntimeError(error)
    chunks = getattr(manifest, "chunks", None)
    if chunks is not None:
        declared = getattr(manifest, "total_chunk_count", None)
        if (not isinstance(chunks, list) or len(chunks) > 1 or (rows and not chunks)
                or (declared is not None and len(chunks) != declared)):
            raise RuntimeError(error)
        for chunk in chunks:
            for name, expected in (("chunk_index", 0), ("row_offset", 0), ("row_count", len(rows))):
                value = getattr(chunk, name, None)
                if type(value) is not int or value != expected:
                    raise RuntimeError(error)
    # SDK None means the optional field was absent. Compare service sizes
    # to each other because local JSON encoding can have a different size.
    sizes = [getattr(manifest, "total_byte_count", None), getattr(result, "byte_count", None)]
    if chunks:
        sizes.append(getattr(chunks[0], "byte_count", None))
    sizes = [size for size in sizes if size is not None]
    if any(type(size) is not int or not 0 <= size <= 2**63 - 1 or size != sizes[0] for size in sizes):
        raise RuntimeError(error)
    return rows
