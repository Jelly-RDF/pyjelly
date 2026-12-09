"""
Reading streams that take much more time or memory to read than their size.

A few bytes can claim a huge frame, repeat a value over millions of rows, or be
many empty frames. The reader must reject these, or read them cheaply.
"""

from __future__ import annotations

import io

import pytest
from google.protobuf.message import DecodeError
from rdflib import Graph, URIRef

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
    MAX_SPARQL_VALUES_PER_BYTE,
    ROWS_BEFORE_RATIO_CHECK,
    SPARQL_VALUES_BEFORE_RATIO_CHECK,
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
    budget = RowBudget(max_per_byte=2)
    # Any number of rows up to the threshold
    budget.add_bytes(1)
    budget.add_rows(ROWS_BEFORE_RATIO_CHECK)
    budget.add_bytes(ROWS_BEFORE_RATIO_CHECK)
    # Then 2 per byte, of the 2^20 + 1 bytes
    budget.add_rows(ROWS_BEFORE_RATIO_CHECK + 2)
    with pytest.raises(JellyConformanceError, match="more than the 2 rows per byte"):
        budget.add_rows(1)


def test_row_budget_without_limit() -> None:
    budget = RowBudget(max_per_byte=None)
    budget.add_bytes(1)
    budget.add_rows(10 * ROWS_BEFORE_RATIO_CHECK)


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
    max_values_per_byte: int | None = MAX_SPARQL_VALUES_PER_BYTE,
) -> int:
    result_sets = read_result_sets(
        io.BytesIO(data),
        GenericStatementSinkAdapter,
        max_rows=max_rows,
        max_values_per_byte=max_values_per_byte,
    )
    return sum(sum(1 for _ in result_set) for result_set in result_sets)


def test_rejects_sparql_rows_above_the_threshold() -> None:
    # Each frame is 5 bytes
    data = sparql_rows(1 << 20, 2)
    with pytest.raises(JellyConformanceError, match="values per byte allowed"):
        count_sparql_rows(data)


def test_sparql_rows_without_limit() -> None:
    data = sparql_rows(1 << 20, 2)
    assert count_sparql_rows(data, max_values_per_byte=None) == 2 << 20


def test_rejects_sparql_rows_above_the_threshold_not_delimited() -> None:
    rows = SPARQL_VALUES_BEFORE_RATIO_CHECK + 1
    frame = jelly.SparqlResultsFrame(options=SPARQL_OPTIONS, row_count=rows)
    data = frame.SerializeToString()
    with pytest.raises(JellyConformanceError, match="values per byte allowed"):
        count_sparql_rows(data, max_rows=rows)
    assert count_sparql_rows(data, max_rows=rows, max_values_per_byte=None) == rows


def wide_sparql_frame(variables: int, rows: int) -> bytes:
    """Return a frame where each variable is bound to one IRI in every row."""
    column = jelly.RdfColumn(name_ids=[1], layouts=[15, rows - 2 - 15])
    frame = jelly.SparqlResultsFrame(
        options=SPARQL_OPTIONS,
        variables=[f"v{i}" for i in range(variables)],
        row_count=rows,
        names=[jelly.RdfLookupEntryPacked(id=1, values=["http://example.org/"])],
        columns=[column] * variables,
    )
    out = io.BytesIO()
    write_delimited(frame, out)
    return out.getvalue()


def test_rejects_wide_sparql_frame() -> None:
    # Fewer rows than the threshold, but more values
    rows = SPARQL_VALUES_BEFORE_RATIO_CHECK // 2
    assert count_sparql_rows(wide_sparql_frame(2, rows)) == rows
    with pytest.raises(JellyConformanceError, match="values per byte allowed"):
        count_sparql_rows(wide_sparql_frame(3, rows))


# Rows of no variables


def test_rows_of_no_variables_count_as_values() -> None:
    decoder = SparqlDecoder(GenericStatementSinkAdapter, max_values=10)
    frame = jelly.SparqlResultsFrame(options=SPARQL_OPTIONS, row_count=11)
    with pytest.raises(JellyConformanceError, match="11 rows of 0 variables"):
        decoder.decode(frame)
    decoder = SparqlDecoder(GenericStatementSinkAdapter, max_values=10)
    frame.row_count = 10
    assert len(decoder.decode(frame).rows) == 10


# IRIs made of long prefixes


def long_prefix_stream(prefix_length: int, names: int) -> bytes:
    """
    Return a Jelly-RDF 1.1 stream of `names` subjects with 2 long prefixes each.

    Each subject IRI is made anew from a prefix of `prefix_length` characters, and
    takes a few bytes to refer to.
    """
    row = jelly.RdfStreamRow
    iri = jelly.RdfIri
    options = jelly.RdfStreamOptions(
        physical_type=jelly.PHYSICAL_STREAM_TYPE_TRIPLES,
        logical_type=jelly.LOGICAL_STREAM_TYPE_FLAT_TRIPLES,
        max_name_table_size=16384,
        max_prefix_table_size=8,
        version=2,
    )
    rows = [
        row(options=options),
        row(prefix=jelly.RdfPrefixEntry(id=1, value="http://a/" + "a" * prefix_length)),
        row(prefix=jelly.RdfPrefixEntry(id=2, value="http://b/" + "b" * prefix_length)),
        row(prefix=jelly.RdfPrefixEntry(id=3, value="http://p/")),
    ]
    rows += [row(name=jelly.RdfNameEntry(value=f"n{i}")) for i in range(names)]
    p = iri(prefix_id=3, name_id=1)
    rows.append(row(triple=jelly.RdfTriple(s_iri=p, p_iri=p, o_iri=p)))
    for i in range(1, names + 1):
        for prefix in (1, 2):
            # The predicate and object repeat
            subject = iri(prefix_id=prefix, name_id=i)
            rows.append(row(triple=jelly.RdfTriple(s_iri=subject)))
    return delimited(jelly.RdfStreamFrame(rows=rows))


def test_rejects_long_prefixes_used_many_times() -> None:
    # 16k IRIs of 10k characters (160 MB) from 20k characters of prefixes
    data = long_prefix_stream(10_000, 8000)
    assert len(data) < 300_000
    with pytest.raises(JellyConformanceError, match="characters of IRIs"):
        list(parse_jelly_flat(io.BytesIO(data)))


def test_long_prefixes_up_to_the_threshold() -> None:
    # 4000 IRIs of 1000 characters, under IRI_CHARS_BEFORE_RATIO_CHECK
    data = long_prefix_stream(1000, 2000)
    assert sum(1 for _ in parse_jelly_flat(io.BytesIO(data))) == 4001


# Namespace declarations


def test_redeclared_prefix_is_bound_once() -> None:
    row = jelly.RdfStreamRow
    options = jelly.RdfStreamOptions(
        physical_type=jelly.PHYSICAL_STREAM_TYPE_TRIPLES,
        logical_type=jelly.LOGICAL_STREAM_TYPE_FLAT_TRIPLES,
        max_name_table_size=128,
        max_prefix_table_size=8,
        version=2,
    )
    rows = [row(options=options)]
    for i in range(2000):
        rows.append(row(name=jelly.RdfNameEntry(id=1, value=f"http://x/{i}/")))
        declaration = jelly.RdfNamespaceDeclaration(
            name="a", value=jelly.RdfIri(name_id=1)
        )
        rows.append(row(namespace=declaration))
    data = delimited(jelly.RdfStreamFrame(rows=rows))
    graph = Graph(bind_namespaces="none").parse(io.BytesIO(data), format="jelly")
    # The last declaration, and no renamed prefixes for the earlier ones
    namespaces = dict(graph.namespaces())
    assert namespaces["a"] == URIRef("http://x/1999/")
    assert not [prefix for prefix in namespaces if prefix[1:].isdigit()]
