"""
Reading streams that take much more time or memory to read than their size.

A few bytes can claim a huge frame, repeat a value over millions of rows, or be
many empty frames. The reader must reject these, or read them cheaply.
"""

from __future__ import annotations

import io

import pytest
from google.protobuf.message import DecodeError

from pyjelly import jelly
from pyjelly.errors import JellyConformanceError
from pyjelly.integrations.generic.decode import GenericStatementSinkAdapter
from pyjelly.integrations.generic.generic_sink import IRI, GenericStatementSink, Triple
from pyjelly.integrations.generic.parse import parse_jelly_flat
from pyjelly.integrations.generic.serialize import guess_stream, stream_frames
from pyjelly.options import (
    MAX_FRAME_SIZE,
    MAX_FRAMES_BEFORE_OPTIONS,
    MAX_ROWS_PER_BYTE,
    MAX_SPARQL_FRAME_ROWS,
    ROWS_BEFORE_RATIO_CHECK,
    LookupPreset,
    StreamParameters,
)
from pyjelly.parse.ioutils import RowBudget, get_options_and_frames, read_delimited
from pyjelly.parse.sparql import SparqlDecoder, read_result_sets
from pyjelly.serialize.ioutils import write_delimited, write_single
from pyjelly.serialize.streams import SerializerOptions
from tests.utils import wire_fuzzer

SPARQL_OPTIONS = jelly.SparqlResultsOptions(max_name_table_size=128, version=1)

# Length prefixes


def test_rejects_length_prefix_above_the_largest_frame() -> None:
    data = wire_fuzzer.varint(MAX_FRAME_SIZE + 1) + b"\x00" * 16
    with pytest.raises(DecodeError, match=f"more than the {MAX_FRAME_SIZE} allowed"):
        read_delimited(io.BytesIO(data))


def test_length_prefix_claiming_more_than_the_input() -> None:
    # The claimed size is not allocated up front, only what is there
    data = wire_fuzzer.varint(MAX_FRAME_SIZE) + b"\x00" * 16
    with pytest.raises(DecodeError, match="ends 2147483631 bytes before"):
        read_delimited(io.BytesIO(data))


def test_length_prefix_up_to_the_largest_frame() -> None:
    data = wire_fuzzer.varint(4) + b"abcd"
    assert read_delimited(io.BytesIO(data), max_size=4) == b"abcd"
    with pytest.raises(DecodeError, match="more than the 3 allowed"):
        read_delimited(io.BytesIO(data), max_size=3)


def test_rejects_length_prefix_longer_than_10_bytes() -> None:
    with pytest.raises(DecodeError, match="longer than 10 bytes"):
        read_delimited(io.BytesIO(b"\xff" * 10 + b"\x01"))


# Frames without rows before the stream options


def rdf_options_frame() -> jelly.RdfStreamFrame:
    options = jelly.RdfStreamOptions(
        physical_type=jelly.PHYSICAL_STREAM_TYPE_TRIPLES,
        logical_type=jelly.LOGICAL_STREAM_TYPE_FLAT_TRIPLES,
        max_name_table_size=128,
        max_prefix_table_size=8,
        version=2,
    )
    return jelly.RdfStreamFrame(rows=[jelly.RdfStreamRow(options=options)])


def delimited(*frames: jelly.RdfStreamFrame) -> bytes:
    out = io.BytesIO()
    for frame in frames:
        write_delimited(frame, out)
    return out.getvalue()


def test_many_empty_frames_before_the_options() -> None:
    count = 100_000
    data = b"\x00" * count + delimited(rdf_options_frame())
    options, frames = get_options_and_frames(io.BytesIO(data))
    assert options.params.version == 2
    # Equal frames are kept once, and given again for each of them
    kept = list(frames)
    assert len(kept) == count + 1
    assert len({id(frame) for frame in kept[:count]}) == 1


def test_frames_before_the_options_keep_their_order() -> None:
    def tagged(value: bytes) -> jelly.RdfStreamFrame:
        return jelly.RdfStreamFrame(metadata={"k": value})

    before = [tagged(b"a"), tagged(b"a"), jelly.RdfStreamFrame(), tagged(b"b")]
    data = delimited(*before, rdf_options_frame())
    _, frames = get_options_and_frames(io.BytesIO(data))
    assert list(frames) == [*before, rdf_options_frame()]


def test_only_empty_frames() -> None:
    _, frames = get_options_and_frames(io.BytesIO(b"\x00" * 1000))
    assert sum(1 for _ in frames) == 1000


def test_rejects_many_different_frames_before_the_options() -> None:
    frames = [
        jelly.RdfStreamFrame(metadata={"k": str(i).encode()})
        for i in range(MAX_FRAMES_BEFORE_OPTIONS + 1)
    ]
    with pytest.raises(JellyConformanceError, match="different frames before"):
        get_options_and_frames(io.BytesIO(delimited(*frames)))
    # One fewer is fine
    data = delimited(*frames[:-1], rdf_options_frame())
    _, read = get_options_and_frames(io.BytesIO(data))
    # And the options frame
    assert sum(1 for _ in read) == MAX_FRAMES_BEFORE_OPTIONS + 1


# Rows per byte


def test_row_budget() -> None:
    budget = RowBudget(max_rows_per_byte=2)
    # Any number of rows up to the threshold
    budget.add(ROWS_BEFORE_RATIO_CHECK, 1)
    budget.add(0, ROWS_BEFORE_RATIO_CHECK)
    # Then 2 per byte, of the 2^20 + 1 bytes
    budget.add(ROWS_BEFORE_RATIO_CHECK + 2, 0)
    with pytest.raises(JellyConformanceError, match="more than the 2 rows per byte"):
        budget.add(1, 0)


def test_row_budget_without_limit() -> None:
    budget = RowBudget(max_rows_per_byte=None)
    budget.add(10 * ROWS_BEFORE_RATIO_CHECK, 1)


def repeated_triple(rows: int, *, delimit: bool) -> bytes:
    """Return a Jelly-RDF 1.2 stream of one triple repeated in `rows` rows."""
    sink = GenericStatementSink()
    ex = "http://example.org/"
    sink.add(Triple(IRI(ex + "s"), IRI(ex + "p"), IRI(ex + "o")))
    options = SerializerOptions(
        logical_type=jelly.LOGICAL_STREAM_TYPE_FLAT_TRIPLES,
        params=StreamParameters(version=3, delimited=False),
        lookup_preset=LookupPreset(max_names=128, max_prefixes=8, max_datatypes=8),
    )
    (frame,) = stream_frames(guess_stream(options, sink), sink)
    batch = frame.columns
    batch.row_count = rows
    # One value repeated in all cells: a run of length + 2 cells
    length = rows - 2
    for column in (batch.subjects, batch.predicates, batch.objects):
        column.layouts[:] = [15, length - 15]
    out = io.BytesIO()
    if delimit:
        write_delimited(frame, out)
    else:
        write_single(frame, out)
    return out.getvalue()


@pytest.mark.parametrize("delimit", [True, False])
def test_repeated_triple_up_to_the_threshold(*, delimit: bool) -> None:
    data = repeated_triple(1000, delimit=delimit)
    assert sum(1 for _ in parse_jelly_flat(io.BytesIO(data))) == 1000


@pytest.mark.parametrize("delimit", [True, False])
def test_rejects_repeated_triple_above_the_threshold(*, delimit: bool) -> None:
    data = repeated_triple(ROWS_BEFORE_RATIO_CHECK + 1, delimit=delimit)
    assert len(data) * MAX_ROWS_PER_BYTE < ROWS_BEFORE_RATIO_CHECK
    with pytest.raises(JellyConformanceError, match="rows per byte allowed"):
        list(parse_jelly_flat(io.BytesIO(data)))


def sparql_rows(rows: int, frames: int) -> bytes:
    """Return a Jelly-SPARQL stream of frames of `rows` rows of no variables."""
    out = io.BytesIO()
    write_delimited(jelly.SparqlResultsFrame(options=SPARQL_OPTIONS), out)
    for _ in range(frames):
        write_delimited(jelly.SparqlResultsFrame(row_count=rows), out)
    return out.getvalue()


def count_sparql_rows(
    data: bytes,
    *,
    max_rows: int = MAX_SPARQL_FRAME_ROWS,
    max_rows_per_byte: int | None = MAX_ROWS_PER_BYTE,
) -> int:
    result_sets = read_result_sets(
        io.BytesIO(data),
        GenericStatementSinkAdapter,
        max_rows=max_rows,
        max_rows_per_byte=max_rows_per_byte,
    )
    return sum(sum(1 for _ in result_set) for result_set in result_sets)


def test_rejects_sparql_rows_above_the_threshold() -> None:
    # Each frame is 5 bytes
    data = sparql_rows(1 << 20, 2)
    with pytest.raises(JellyConformanceError, match="rows per byte allowed"):
        count_sparql_rows(data)


def test_sparql_rows_without_limit() -> None:
    data = sparql_rows(1 << 20, 2)
    assert count_sparql_rows(data, max_rows_per_byte=None) == 2 << 20


def test_rejects_sparql_rows_above_the_threshold_not_delimited() -> None:
    rows = ROWS_BEFORE_RATIO_CHECK + 1
    frame = jelly.SparqlResultsFrame(options=SPARQL_OPTIONS, row_count=rows)
    data = frame.SerializeToString()
    with pytest.raises(JellyConformanceError, match="rows per byte allowed"):
        count_sparql_rows(data, max_rows=rows)
    assert count_sparql_rows(data, max_rows=rows, max_rows_per_byte=None) == rows


# Rows of no variables


def test_rows_of_no_variables_count_as_values() -> None:
    decoder = SparqlDecoder(GenericStatementSinkAdapter, max_values=10)
    frame = jelly.SparqlResultsFrame(options=SPARQL_OPTIONS, row_count=11)
    with pytest.raises(JellyConformanceError, match="11 rows of 0 variables"):
        decoder.decode(frame)
    decoder = SparqlDecoder(GenericStatementSinkAdapter, max_values=10)
    frame.row_count = 10
    assert len(decoder.decode(frame).rows) == 10
