"""L1 parquet writer option invariants."""

from __future__ import annotations


def test_writer_kwargs_derived_from_schema() -> None:
    import pyarrow as pa

    from src.storage.parquet_options import L1_DATA_PAGE_BYTES, L1_ZSTD_LEVEL, l1_encoding_metadata, l1_parquet_writer_kwargs

    schema = pa.schema(
        [
            pa.field("price", pa.int64()),
            pa.field("recv_wall_ns", pa.int64()),
            pa.field("symbol", pa.string()),
            pa.field("raw", pa.string()),
            pa.field("exchange_event_time", pa.string()),
        ]
    )
    kwargs = l1_parquet_writer_kwargs(schema)
    assert kwargs["compression"] == "zstd"
    assert kwargs["compression_level"] == L1_ZSTD_LEVEL
    assert kwargs["data_page_size"] == L1_DATA_PAGE_BYTES
    assert kwargs["use_dictionary"] == ["symbol"]
    assert kwargs["column_encoding"] == {"price": "DELTA_BINARY_PACKED", "recv_wall_ns": "DELTA_BINARY_PACKED"}
    assert l1_encoding_metadata() == {"krx_l1_encoding": "v2"}


def test_v2_marker_is_read_from_footer_metadata(tmp_path) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq

    from src.storage.parquet_options import has_l1_v2_encoding, l1_encoding_metadata

    path = tmp_path / "marked.parquet"
    table = pa.table({"seq": [1, 2]})
    with pq.ParquetWriter(path, table.schema) as writer:
        writer.write_table(table)
        writer.add_key_value_metadata(l1_encoding_metadata())

    assert has_l1_v2_encoding(pq.read_metadata(path).metadata)
    assert not has_l1_v2_encoding(pq.ParquetFile(path).schema_arrow.metadata)
    assert not has_l1_v2_encoding(None)
    assert not has_l1_v2_encoding({b"krx_l1_encoding": b"v1"})
