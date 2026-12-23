package org.llm4s.rag.permissions.pg

import org.llm4s.error.ProcessingError
import org.llm4s.types.Result
import org.llm4s.util.Redaction
import org.llm4s.vectorstore.{ KeywordSearchResult, PgIdentifiers, PgMetadataJson }

import java.sql.{ Connection, PreparedStatement }
import java.util.Locale
import scala.collection.mutable.ArrayBuffer
import scala.util.{ Try, Using }

/** BM25 through pg_textsearch. */
final private[pg] class Bm25Backend(k1: Double, b: Double) extends PgKeywordBackend {

  private def indexName(tableName: String): String =
    PgIdentifiers.index(tableName, "_content_bm25").toLowerCase(Locale.ROOT)

  override def initialize(conn: Connection, tableName: String): Result[Unit] =
    Try {
      val index = indexName(tableName)
      Using.resource(conn.createStatement()) { stmt =>
        stmt.execute("CREATE EXTENSION IF NOT EXISTS pg_textsearch")
        // builds over the rows already there, so nothing is embedded again
        stmt.execute(
          s"CREATE INDEX IF NOT EXISTS $index ON $tableName USING bm25 (content) " +
            s"WITH (text_config='${PgSearchIndex.TextSearchConfig}', k1=$k1, b=$b)"
        )
        // fails here, not at the first query, if the library cannot be used
        stmt.execute(s"SELECT to_bm25query('probe', '$index')")
      }
      existingOptions(conn, index)
    }.toEither.left
      .map(e => failure(s"BM25 keyword search is not available: ${Redaction.scrubKnown(e.getMessage)}"))
      .flatMap { options =>
        val same = options.get("k1").flatMap(_.toDoubleOption).contains(k1) &&
          options.get("b").flatMap(_.toDoubleOption).contains(b)
        if (same) Right(())
        else
          Left(
            failure(
              s"Index ${indexName(tableName)} exists with other options than k1=$k1, b=$b. Drop it to rebuild it."
            )
          )
      }

  private def failure(message: String): ProcessingError = ProcessingError("pg-search-index-bm25", message)

  private def existingOptions(conn: Connection, index: String): Map[String, String] =
    Using.resource(conn.prepareStatement("SELECT unnest(reloptions) FROM pg_class WHERE oid = to_regclass(?)")) {
      stmt =>
        stmt.setString(1, index)
        Using.resource(stmt.executeQuery()) { rs =>
          val options = ArrayBuffer[(String, String)]()
          while (rs.next())
            rs.getString(1).split("=", 2) match {
              case Array(key, value) => options += key -> value
              case _                 => ()
            }
          options.toMap
        }
    }

  override def search(
    conn: Connection,
    tableName: String,
    whereClause: String,
    bind: (Connection, PreparedStatement, Int) => Int,
    queryText: String,
    topK: Int
  ): Seq[KeywordSearchResult] = {
    val distance = s"content <@> to_bm25query(?, '${indexName(tableName)}')"
    // pg_textsearch returns negative scores, lower being better; 0 is a row that does not match
    val sql = s"""
      SELECT id, content, metadata, -distance AS score
      FROM (
        SELECT id, content, metadata, $distance AS distance
        FROM $tableName
        WHERE $whereClause
        ORDER BY $distance, id
        LIMIT ?
      ) AS ranked
      WHERE distance < 0
      ORDER BY score DESC, id
    """

    Using.resource(conn.prepareStatement(sql)) { stmt =>
      stmt.setString(1, queryText)
      val next = bind(conn, stmt, 2)
      stmt.setString(next, queryText)
      stmt.setInt(next + 1, topK)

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
