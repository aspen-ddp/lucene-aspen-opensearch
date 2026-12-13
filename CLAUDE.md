## Project Overview

lucene-aspen-opensearch is an OpenSearch plugin, written in Scala 3, that stores each shard's Lucene index and translog
in Aspen through lucene-aspen (`../lucene-aspen`): an `AspenDirectory` per shard, replicas reading the primary's index
in place, and a translog over lucene-aspen's `AspenLog` that keeps no local files. `docs/Design.md` describes the design
as implemented, and marks what is still planned. The dated specs in `docs/superpowers/specs/` record how each part was
decided. `Todo.txt` lists the remaining gaps with OpenSearch's own remote-backed storage, in priority order.

**Keep `docs/Design.md` current.** Every important design decision, and every change that affects what it describes
(how OpenSearch's engine, translog, store and replicas map onto lucene-aspen, the work-arounds for OpenSearch
internals, settings and defaults, trade-offs, packaging, operational requirements), updates `docs/Design.md` in the
same change. A part that is designed but not yet built is marked as planned there; mark it implemented when it lands.

## lucene-aspen
- lucene-aspen is a library here, consumed like any other: `sbt publishLocal` in `../lucene-aspen` publishes it.
  **Rerun it after every lucene-aspen change**, or this repository keeps building against the old jars
- lucene-aspen stays agnostic of its users. Nothing OpenSearch-specific goes there, in code or docs. When this project
  needs something from it, make the change there as a general library feature, following its `CLAUDE.md` (its tests,
  its `docs/Design.md`), publish it locally, then use it here. Each `Todo.txt` item lists what it needs from lucene-aspen
- Read lucene-aspen's `CLAUDE.md` and `docs/Design.md` before relying on its behaviour: the writer fence, leases and
  their timing, the reader modes, NRT publishing and `AspenLog`'s rules (one instance per name, a broken log is
  reopened, the record size limit)
- Aspen (`../aspen`) is lucene-aspen's dependency; its rules apply to anything here that uses Aspen directly. Do not put
  code in a package under `io.github.aspen_ddp.aspen`

## OpenSearch
- Targets OpenSearch 3.10.1; a checkout is at `../OpenSearch` for reference. Lucene's version follows OpenSearch's
  (10.6.0), here and in lucene-aspen
- The plugin builds against stock OpenSearch. Internals OpenSearch keeps from plugins are worked around in the plugin
  (see "Reaching OpenSearch engine internals" in the translog spec); changing OpenSearch upstream is the long-term fix,
  tracked in `Todo.txt`
- `InternalTranslogManager`, `Translog`, `InternalEngine` and `IndexShard` are the reference for translog and engine
  behaviour; OpenSearch's `TranslogTests`, `InternalEngineTests` and `EngineTestCase` for what to test
- The plugin zip carries this project's jars, lucene-aspen, Aspen and their dependencies, never OpenSearch's or
  Lucene's. OpenSearch refuses a plugin that duplicates classes on its own classpath: shade clashing packages

## Building and Testing
- Not set up yet: the sbt build is the first step of `Todo.txt` item 1. It will mirror lucene-aspen's: `sbt test`, or
  `sbt 'testOnly *TestName -- -z "test substring"'` for one test, against an in-memory Aspen system (Aspen's test
  fixtures, as lucene-aspen's tests use them)

## Development Rules
- Prefer Scala 3 "quiet mode" syntax. Braces should still be used when they clearly enhance readability
- Prefer indented if/then/else syntax. Avoid single lines e.g. "if a == 1 then value" unless it enhances readability
- Code under `io.github.aspen_ddp.lucene.opensearch`
- Crash-only: there is no clean shutdown process. Anything released on close must also expire on its own. A shard must
  never need a local file to recover
