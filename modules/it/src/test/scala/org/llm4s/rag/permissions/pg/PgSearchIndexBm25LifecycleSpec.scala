package org.llm4s.rag.permissions.pg

import org.llm4s.it.tags.Docker
import org.llm4s.rag.permissions._
import org.llm4s.security.Secret
import org.llm4s.vectorstore.{ FusionStrategy, HybridFusion, MetadataFilter }
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/**
 * BM25 keyword search through writes, filters and fusion. Set PGTEXTSEARCH_TEST_URL (and PGVECTOR_USER,
 * PGVECTOR_PASSWORD) to enable it.
 */
@Docker
class PgSearchIndexBm25LifecycleSpec extends AnyFlatSpec with Matchers with BeforeAndAfterAll {

  private val url      = sys.env.get("PGTEXTSEARCH_TEST_URL")
  private val user     = sys.env.getOrElse("PGVECTOR_USER", "postgres")
  private val password = Secret(sys.env.getOrElse("PGVECTOR_PASSWORD", "postgres"))
  private val table    = "test_bm25_life_vectors"
  private val root     = PgSuiteCleanup.runRoot("pg-bm25-life")

  // the default ranking and the BM25 one share connections and table
  private var indexes: Option[(PgSearchIndex, PgSearchIndex)] = None

  private def ok[A](result: org.llm4s.types.Result[A]): A = result.fold(e => fail(e.message), identity)

  override def beforeAll(): Unit = {
    super.beforeAll()
    url.foreach { u =>
      PgSuiteCleanup.dropOwnTables(u, user, password, Seq(table))
      val base = ok(PgSearchIndex.fromJdbcUrl(u, user, password, table))
      ok(base.initializeSchema())
      ok(base.collections.create(CollectionConfig.publicParent(root)))
      // written before the BM25 index exists, as on an existing deployment
      ok(base.collections.create(CollectionConfig.publicLeaf(CollectionPath.unsafe(s"${root.value}/existing"))))
      ok(base.ingest(CollectionPath.unsafe(s"${root.value}/existing"), "old", chunk("an older narwhal record")))
      val bm25 = ok(base.withKeywordRanking(PgKeywordRanking.Bm25()))
      ok(bm25.initializeSchema())
      indexes = Some((base, bm25))
    }
  }

  override def afterAll(): Unit = {
    for {
      (base, _) <- indexes
      u         <- url
    } {
      PgSuiteCleanup.removeOwn(base, root, u, user, password, Seq(table))
      base.close()
    }
    super.afterAll()
  }

  private def base: PgSearchIndex = {
    assume(indexes.isDefined, "PGTEXTSEARCH_TEST_URL is not set")
    indexes.get._1
  }

  private def index: PgSearchIndex = {
    assume(indexes.isDefined, "PGTEXTSEARCH_TEST_URL is not set")
    indexes.get._2
  }

  private def chunk(text: String, vector: Array[Float] = Array(0.1f, 0.2f, 0.3f)) =
    Seq(ChunkWithEmbedding(text, vector, 0))

  private def leaf(name: String): CollectionPath = {
    val path = CollectionPath.unsafe(s"${root.value}/$name")
    ok(index.collections.create(CollectionConfig.publicLeaf(path)))
    path
  }

  private def search(path: CollectionPath, query: String, filter: Option[MetadataFilter] = None) =
    ok(index.keywordQuery(UserAuthorization.Admin, CollectionPattern.Exact(path), query, 10, filter)).map(_.content)

  "BM25 keyword search" should "cover rows written before its index was built" in {
    val path = CollectionPath.unsafe(s"${root.value}/existing")
    search(path, "narwhal") shouldBe Seq("an older narwhal record")
  }

  it should "follow a re-ingest, a move and a delete" in {
    val from = leaf("from")
    val to   = leaf("to")

    ok(index.ingest(from, "doc", chunk("first pelican draft")))
    ok(index.ingest(from, "doc", chunk("second flamingo draft")))
    search(from, "pelican") shouldBe empty
    search(from, "flamingo") should have size 1

    ok(index.moveDocument(to, "doc", chunk("second flamingo draft")))
    search(from, "flamingo") shouldBe empty
    search(to, "flamingo") should have size 1

    ok(index.deleteDocument(to, "doc"))
    search(to, "flamingo") shouldBe empty
  }

  it should "fill topK under a selective metadata filter" in {
    val path = leaf("filtered")
    (1 to 50).foreach(i => ok(index.ingest(path, s"de-$i", chunk("otter otter otter"), Map("lang" -> "de"))))
    (1 to 10).foreach { i =>
      ok(index.ingest(path, s"en-$i", chunk(s"an otter seen by the river $i"), Map("lang" -> "en")))
    }

    val hits = search(path, "otter", Some(MetadataFilter.Equals("lang", "en")))
    hits should have size 10
    all(hits) should startWith("an otter")
  }

  it should "give scores that work with RRF and weighted fusion" in {
    val path  = leaf("fusion")
    val query = Array(1.0f, 0.0f, 0.0f)
    ok(index.ingest(path, "best", chunk("lynx lynx", query)))
    ok(index.ingest(path, "weak", chunk("a lynx among many other animals in the forest", Array(0.0f, 1.0f, 0.0f))))

    val keyword = ok(index.keywordQuery(UserAuthorization.Admin, CollectionPattern.Exact(path), "lynx", 10))
    val vector  = ok(index.query(UserAuthorization.Admin, CollectionPattern.Exact(path), query, 10))

    Seq(FusionStrategy.RRF(), FusionStrategy.WeightedScore(0.5, 0.5)).foreach { strategy =>
      val fused = HybridFusion.fuse(strategy, vector, keyword, 10)
      fused.head.content shouldBe "lynx lynx"
      fused.map(_.score) shouldBe fused.map(_.score).sorted.reverse
    }
  }

  it should "refuse an existing index with other options, and options out of range" in {
    ok(base.withKeywordRanking(PgKeywordRanking.Bm25(k1 = 2.0))).initializeSchema().isLeft shouldBe true
    base.withKeywordRanking(PgKeywordRanking.Bm25(b = 2.0)).isLeft shouldBe true
  }
}
