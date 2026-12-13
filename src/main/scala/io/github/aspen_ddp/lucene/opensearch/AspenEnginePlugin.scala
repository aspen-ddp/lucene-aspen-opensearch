package io.github.aspen_ddp.lucene.opensearch

import org.opensearch.plugins.{EnginePlugin, Plugin}

class AspenEnginePlugin extends Plugin with EnginePlugin:
  LinkageCheck.run()
