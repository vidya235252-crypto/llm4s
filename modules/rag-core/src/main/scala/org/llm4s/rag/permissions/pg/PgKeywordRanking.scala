package org.llm4s.rag.permissions.pg

/** How [[PgSearchIndex.keywordQuery]] ranks chunks; select one with [[PgSearchIndex.withKeywordRanking]]. */
sealed trait PgKeywordRanking

object PgKeywordRanking {

  /** Stock PostgreSQL full-text search, ranked with `ts_rank_cd`. The default. */
  case object TsRank extends PgKeywordRanking

  /**
   * BM25 through the pg_textsearch extension: PostgreSQL 17 or later, with the library in
   * `shared_preload_libraries`. A chunk matches if it holds any of the query's words; quoted phrases, `or` and `-`
   * are not operators here. Word rarity is computed over the whole table, including chunks the caller cannot read.
   *
   * @param k1 term frequency saturation, 0.1 to 10
   * @param b length normalisation, 0 to 1
   */
  final case class Bm25(k1: Double = 1.2, b: Double = 0.75) extends PgKeywordRanking
}
