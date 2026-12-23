package org.llm4s.rag.permissions.pg

import org.llm4s.it.tags.Docker
import org.llm4s.rag.permissions._
import org.llm4s.security.Secret
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/**
 * BM25 keyword search. Needs PostgreSQL 17+ with pgvector and pg_textsearch: set PGTEXTSEARCH_TEST_URL (and
 * PGVECTOR_USER, PGVECTOR_PASSWORD) to enable it.
 */
@Docker
class PgSearchIndexBm25Spec extends AnyFlatSpec with Matchers with BeforeAndAfterAll {

  private val url      = sys.env.get("PGTEXTSEARCH_TEST_URL")
  private val user     = sys.env.getOrElse("PGVECTOR_USER", "postgres")
  private val password = Secret(sys.env.getOrElse("PGVECTOR_PASSWORD", "postgres"))
  private val table    = "test_bm25_vectors"
  private val root     = PgSuiteCleanup.runRoot("pg-bm25")

  private var searchIndex: Option[PgSearchIndex] = None

  override def beforeAll(): Unit = {
    super.beforeAll()
    url.foreach { u =>
      PgSuiteCleanup.dropOwnTables(u, user, password, Seq(table))
      val built = for {
        base  <- PgSearchIndex.fromJdbcUrl(u, user, password, table)
        index <- base.withKeywordRanking(PgKeywordRanking.Bm25())
        _     <- index.initializeSchema()
        _     <- index.collections.create(CollectionConfig.publicParent(root))
      } yield index
      searchIndex = Some(built.fold(e => fail(e.message), identity))
    }
  }

  override def afterAll(): Unit = {
    for {
      index <- searchIndex
      u     <- url
    } PgSuiteCleanup.removeOwn(index, root, u, user, password, Seq(table))
    searchIndex.foreach(_.close())
    super.afterAll()
  }

  private def index: PgSearchIndex = {
    assume(searchIndex.isDefined, "PGTEXTSEARCH_TEST_URL is not set")
    searchIndex.get
  }

  private def leaf(name: String): CollectionPath = {
    val path = CollectionPath.unsafe(s"${root.value}/$name")
    index.collections.create(CollectionConfig.publicLeaf(path)).isRight shouldBe true
    path
  }

  private def add(path: CollectionPath, doc: String, text: String, readableBy: Set[PrincipalId] = Set.empty): Unit =
    index
      .ingest(path, doc, Seq(ChunkWithEmbedding(text, Array(0.1f, 0.2f, 0.3f), 0)), Map.empty, readableBy)
      .isRight shouldBe true

  private def search(path: CollectionPath, query: String, auth: UserAuthorization = UserAuthorization.Admin) =
    index
      .keywordQuery(auth, CollectionPattern.Exact(path), query, 10)
      .fold(e => fail(e.message), identity)

  "BM25 keyword search" should "rank the rarer term higher and return only matches, with positive scores" in {
    val path = leaf("rarity")
    add(path, "common", "apple banana")
    add(path, "rare", "zebra banana")
    (1 to 8).foreach(i => add(path, s"filler-$i", "apple cherry"))
    add(path, "unrelated", "holiday rota")

    val hits = search(path, "apple zebra")
    hits.head.content shouldBe "zebra banana"
    hits.map(_.content) should not contain "holiday rota"
    all(hits.map(_.score)) should be > 0.0
  }

  it should "rank a short chunk above a long one" in {
    val path = leaf("length")
    add(path, "long", "giraffe among many other unrelated words about annual planning and travel")
    add(path, "short", "giraffe enclosure")

    search(path, "giraffe").head.content shouldBe "giraffe enclosure"
  }

  it should "apply chunk permissions inside the query" in {
    val path           = leaf("permissions")
    val reader         = index.principals.getOrCreate(ExternalPrincipal.User("bm25-reader@example.com"))
    val other          = index.principals.getOrCreate(ExternalPrincipal.User("bm25-other@example.com"))
    val (mine, theirs) = (reader.toOption.get, other.toOption.get)
    (1 to 50).foreach(i => add(path, s"hidden-$i", "walrus walrus walrus", Set(theirs)))
    (1 to 10).foreach(i => add(path, s"mine-$i", s"a walrus seen near the harbour $i", Set(mine)))

    val hits = search(path, "walrus", UserAuthorization.forUser(mine, Set.empty))
    hits should have size 10
    all(hits.map(_.content)) should startWith("a walrus")
  }
}
