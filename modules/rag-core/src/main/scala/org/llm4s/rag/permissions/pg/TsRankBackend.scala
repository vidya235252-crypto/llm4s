package org.llm4s.rag.permissions.pg

import org.llm4s.types.Result
import org.llm4s.vectorstore.{ KeywordSearchResult, PgMetadataJson }

import java.sql.{ Connection, PreparedStatement }
import scala.collection.mutable.ArrayBuffer
import scala.util.Using

/** Stock PostgreSQL full-text search, ranked with `ts_rank_cd`. The default backend. */
private[pg] object TsRankBackend extends PgKeywordBackend {

  // PgSchemaManager.extendVectorsTable already creates the GIN index this search uses
  override def initialize(conn: Connection, tableName: String): Result[Unit] = Right(())

  override def search(
    conn: Connection,
    tableName: String,
    whereClause: String,
    bind: (Connection, PreparedStatement, Int) => Int,
    queryText: String,
    topK: Int
  ): Seq[KeywordSearchResult] = {
    val sql = s"""
      SELECT id, content, metadata, ts_rank_cd(${PgSearchIndex.ContentTsVector}, tsq) AS score
      FROM $tableName, websearch_to_tsquery('${PgSearchIndex.TextSearchConfig}', ?) AS tsq
      WHERE ${PgSearchIndex.ContentTsVector} @@ tsq AND $whereClause
      ORDER BY score DESC, id
      LIMIT ?
    """

    Using.resource(conn.prepareStatement(sql)) { stmt =>
      stmt.setString(1, queryText)
      val next = bind(conn, stmt, 2)
      stmt.setInt(next, topK)

      Using.resource(stmt.executeQuery()) { rs =>
        val buffer = ArrayBuffer[KeywordSearchResult]()
        while (rs.next())
          buffer += KeywordSearchResult(
            id = rs.getString("id"),
            content = Option(rs.getString("content")).getOrElse(""),
            score = rs.getDouble("score"),
            metadata = PgMetadataJson.read(rs.getString("metadata"))
          )
        buffer.toSeq
      }
    }
  }
}
