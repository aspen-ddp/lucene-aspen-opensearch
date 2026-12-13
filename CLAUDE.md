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
- Targets a fork of OpenSearch, `aspen-ddp/OpenSearch`, checked out at `../OpenSearch`. **All OpenSearch changes go on
  its branch `lucene-on-aspen`**, kept rebasable on upstream main. The plugin builds against that branch's
  3.11.0-SNAPSHOT jars: run `./gradlew publishToMavenLocal` there after every OpenSearch change, as `sbt publishLocal`
  is run for lucene-aspen. Lucene's version follows the fork's (10.6.1), here and in lucene-aspen
- No work-arounds for internals OpenSearch keeps from plugins: change OpenSearch instead. Each change is a general
  extension point that fits OpenSearch's architecture (as `EnginePlugin`'s hooks are resolved in `EngineConfigFactory`
  and carried on `EngineConfig`), behaves exactly as before for indices that do not use it, and meets OpenSearch's
  contribution standards (spotless, javadoc, `@ExperimentalApi` on new API, tests in its own suites), so it can be
  proposed upstream as is
- `InternalTranslogManager`, `Translog`, `InternalEngine` and `IndexShard` are the reference for translog and engine
  behaviour; OpenSearch's `TranslogTests`, `InternalEngineTests` and `EngineTestCase` for what to test
- The plugin zip carries this project's jars, lucene-aspen, Aspen and their dependencies, never OpenSearch's or
  Lucene's. OpenSearch refuses a plugin that duplicates classes on its own classpath: shade clashing packages

## Building and Testing
- `sbt test`, or `sbt 'testOnly *TestName -- -z "test substring"'` for one test, against an in-memory Aspen system
  (Aspen's test fixtures, as lucene-aspen's tests use them)
- `sbt pluginZip` builds `target/lucene-aspen-opensearch-<version>.zip`; `scripts/check-plugin-loads.sh ../OpenSearch`
  installs it into a copy of the fork's local distribution, starts a node and checks the plugin loads without jar hell.
  Rerun both after any dependency bump (a new clash needs a shade rule: see `build.sbt`)
- Publish steps: `sbt publishLocal` in `../aspen` and `../lucene-aspen`; in `../OpenSearch` (branch `lucene-on-aspen`)
  `JAVA_HOME=<a JDK 21 with javac> ./gradlew publishToMavenLocal localDistro`. Its sandbox modules (which the fork's
  change also touches) build only with `-Dsandbox.enabled=true` under `JAVA_HOME=/usr/lib/jvm/java-25-openjdk-amd64`

## Development Rules
- Prefer Scala 3 "quiet mode" syntax. Braces should still be used when they clearly enhance readability
- Prefer indented if/then/else syntax. Avoid single lines e.g. "if a == 1 then value" unless it enhances readability
- Code under `io.github.aspen_ddp.lucene.opensearch`
- Crash-only: there is no clean shutdown process. Anything released on close must also expire on its own. A shard must
  never need a local file to recover
