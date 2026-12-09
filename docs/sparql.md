# SPARQL query results

pyjelly reads and writes SPARQL query results in [Jelly-SPARQL]({{ proto_link("specification/sparql/") }}): the results of `SELECT` queries (solution sequences) and `ASK` queries (boolean results). Like Jelly-RDF, it is a compact binary format that can be written and read as a stream.

The media type of Jelly-SPARQL is `application/x-jelly-sparql`, and the file extension is `.jellys`.

## Usage with RDFLib

With pyjelly installed, RDFLib reads and writes query results in the `jelly` format, like it does `json` or `xml`:

{{ code_example('rdflib/09_sparql_results.py') }}

`Result.parse` returns a `JellySparqlResult` (from `pyjelly.integrations.rdflib.sparql`), which is an RDFLib `Result` with more attributes:

- `truncated` – `True` if the stream ended without indicating that the results are complete. pyjelly also issues a `JellyTruncatedResultsWarning` then. A stream cut in the middle of a frame can't be read at all, and raises `JellyConformanceError`.
- `error` – why the results are incomplete, in a [sequence of results](#sequences-of-results). See: [incomplete results](#incomplete-results).
- `links` – the IRIs of links that describe the results, like `head.link` in [SPARQL JSON results](https://www.w3.org/TR/sparql12-results-json/).

RDFLib does not support RDF 1.2 yet, so triple terms and literals with a base direction can be read only with the [generic API](#generic-api).

### Querying a SPARQL endpoint

RDFLib's `SPARQLStore` can ask a SPARQL endpoint for Jelly-SPARQL, if the endpoint offers it (e.g., Apache Jena Fuseki with the [Jelly-JVM plugin](https://w3id.org/jelly/jelly-jvm/dev/getting-started-plugins/)):

```python
from rdflib import Graph
from rdflib.plugins.stores.sparqlstore import SPARQLStore

store = SPARQLStore(
    "http://localhost:3030/dataset/sparql",
    returnFormat="application/x-jelly-sparql",
)
for row in Graph(store=store).query("SELECT * WHERE { ?s ?p ?o } LIMIT 10"):
    print(row)
```

!!! warning

    Use the media type, `application/x-jelly-sparql`, as `returnFormat`, not `jelly`.

### Large results

By default, `Result.parse` reads all rows at once. With `Result.parse(file, format="jelly", lazy=True)`, the rows are read as the result is iterated, like RDFLib does with the results of its own queries. The stream must then stay open until you are done with the result.

When writing, the rows of an RDFLib result are written as the query makes them, so the first frames are written before the query is done. Each frame is flushed when it's written.

{{ code_example('rdflib/10_sparql_results_lazy.py') }}

!!! note

    Iterate a lazy result with a `for` loop. `list(result)`, `len(result)` and `bool(result)` read all of its rows first, as for any RDFLib result.

A frame can repeat one value over many rows, so a few bytes of Jelly-SPARQL can stand for millions of rows. To keep a small response from using up memory, pyjelly counts the values (rows times variables) and allows at most 10 per byte read once a stream has more than 2^20 of them. Beyond that, it raises `JellyConformanceError`. If you trust the endpoint and its results repeat the same values a lot, turn the check off with `Result.parse(file, format="jelly", max_values_per_byte=None)`.

### Incomplete results

A query can fail after some of its results were already written, for example in case of a timeout, or a broken backend. Jelly-SPARQL then ends the stream with an error, so that readers know that the results are incomplete. pyjelly does this for you: if getting a row fails while results are being written, the stream ends with the error, and the error is raised.

When reading such results, pyjelly raises `JellyIncompleteResultsError` after the rows that were read. Its `error` attribute is the message of the writer, and its `result` attribute contains the results read before the error:

```python
from pyjelly.errors import JellyIncompleteResultsError

try:
    result = Result.parse(file, format="jelly")
except JellyIncompleteResultsError as error:
    print(f"The query failed: {error.error}")
    partial_result = error.result
```

If you write results that you read from Jelly-SPARQL, and they were incomplete or truncated, pyjelly writes them as incomplete too.

### Options

To change how results are written, pass `SparqlOptions` to `serialize`:

```python
from pyjelly.options import LookupPreset, SparqlOptions

options = SparqlOptions(
    # Sizes of the lookups, see below
    lookup_preset=LookupPreset(max_names=4096, max_prefixes=256, max_datatypes=32),
    # How many values (rows times variables) a frame may have, at most
    frame_values=1024,
)
results.serialize(destination="results.jellys", format="jelly", options=options)
```

The default lookup sizes are 8192 names, 1024 prefixes and 64 datatypes, and a frame has at most 4096 values by default. Readers accept lookups of up to 16384 names, 4096 prefixes and 256 datatypes.

!!! note

    `LookupPreset()` without arguments has the smaller defaults of Jelly-RDF (4000 names, 150 prefixes and 32 datatypes), not the defaults of `SparqlOptions`. Give all three sizes when you make a `LookupPreset` for SPARQL results.

With `delimited=False`, the results are written as one frame without its size, e.g., to be used in Kafka or MQTT. Then the lookups must be large enough to store all terms of the result set. Files and HTTP responses must be delimited, which is the default. To send the frames of the results as separate messages, see [writing frame by frame](#writing-frame-by-frame).

### Sequences of results

A Jelly-SPARQL stream can also contain a sequence of results, e.g., the answers to a stream of queries, or to a query evaluated again and again. This is the `PUNCTUATED` stream type of Jelly-SPARQL. To write and read such a stream, use the functions in `pyjelly.integrations.rdflib.sparql`:

```python
from pyjelly.integrations.rdflib.sparql import (
    parse_jelly_sparql_sequence,
    serialize_jelly_sparql_sequence,
)

with open("answers.jellys", "wb") as file:
    serialize_jelly_sparql_sequence([result_1, result_2, ask_result], file)

with open("answers.jellys", "rb") as file:
    for result in parse_jelly_sparql_sequence(file):
        print(result.type, len(result))
```

The lookups are shared by the results of the stream, so the terms they have in common are written once.

An incomplete result doesn't end a sequence, as there may be more results after it. `parse_jelly_sparql_sequence` doesn't raise an error for it, but sets its `error` attribute, so check it.

## Generic API

The [generic API](generic-sink.md) supports all of RDF 1.2. A row is a tuple with one value per variable, or `None` if the variable is unbound:

{{ code_example('generic/10_sparql_results.py') }}

`parse_jelly_sparql` returns a `SparqlResultSet`. Its rows are read as you iterate it, so the input must stay open until then, and the rows can be iterated only once. If the results are incomplete, iterating the rows raises `JellyIncompleteResultsError` after the last row.

`serialize_jelly_sparql_ask` writes the result of an `ASK` query. `parse_jelly_sparql_sequence` and `serialize_jelly_sparql_sequence` read and write [sequences of results](#sequences-of-results).

### Writing frame by frame

To write results frame by frame, e.g., to send each frame as a message over Kafka, use `SparqlStream` directly. It works with the terms of RDFLib (`pyjelly.integrations.rdflib.sparql.sparql_stream()`) or of the generic API (`pyjelly.integrations.generic.sparql.sparql_stream()`):

```python
from pyjelly.integrations.generic.sparql import sparql_stream

stream = sparql_stream()
stream.start(["person", "name"])
for row in rows:
    # A frame, when it is full
    if frame := stream.row(row):
        send(frame.SerializeToString())
# The last frame of the results, which says they are complete
send(stream.end().SerializeToString())
```

If the results can't be completed, end them with `stream.end("why")` instead.

## Conformance

pyjelly passes the [conformance tests of Jelly-SPARQL]({{ proto_link("conformance/sparql-test-cases/") }}), with the generic API. The RDFLib integration passes all tests except those that use RDF 1.2 terms.
