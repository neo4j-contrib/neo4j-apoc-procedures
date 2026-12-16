package apoc.vectordb;

import apoc.util.RecordingHttpServer;
import apoc.util.RecordingHttpServer.RecordedRequest;
import apoc.util.TestUtil;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.neo4j.dbms.api.DatabaseManagementService;
import org.neo4j.graphdb.GraphDatabaseService;
import org.neo4j.graphdb.Label;
import org.neo4j.graphdb.Node;
import org.neo4j.graphdb.Transaction;
import org.neo4j.test.TestDatabaseManagementServiceBuilder;

import java.util.List;
import java.util.Map;

import static apoc.util.MapUtil.map;
import static apoc.util.TestUtil.testCall;
import static apoc.vectordb.VectorDbHandler.Type.QDRANT;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.neo4j.configuration.GraphDatabaseSettings.DEFAULT_DATABASE_NAME;
import static org.neo4j.configuration.GraphDatabaseSettings.SYSTEM_DATABASE_NAME;

/**
 * A config stored via `apoc.vectordb.configure` can only be used from the database it was configured for.
 * Multiple databases are not available with the in-process community test setup, so configs "of another database"
 * are created directly in the system database. See `VectorDbMultiDbTest` in `extended-it` for real databases and aliases.
 */
public class VectorDbDatabaseScopingTest {
    private static final String OTHER_DB = "otherdb";
    private static final String KEY = "shared-key";
    private static final String QDRANT_INFO = "CALL apoc.vectordb.qdrant.info($hostOrKey, 'demo-collection', {})";
    private static final Label QDRANT_LABEL = Label.label(QDRANT.get().getLabel());

    @ClassRule
    public static TemporaryFolder storeDir = new TemporaryFolder();

    private static DatabaseManagementService dbms;
    private static GraphDatabaseService sysDb;
    private static GraphDatabaseService db;
    private static RecordingHttpServer server;
    private static String url;

    @BeforeClass
    public static void setUp() throws Exception {
        server = new RecordingHttpServer("{}");
        url = "http://localhost:" + server.getPort();

        dbms = new TestDatabaseManagementServiceBuilder(storeDir.getRoot().toPath()).build();
        sysDb = dbms.database(SYSTEM_DATABASE_NAME);
        db = dbms.database(DEFAULT_DATABASE_NAME);
        TestUtil.registerProcedure(db, VectorDb.class, Qdrant.class);
    }

    @AfterClass
    public static void tearDown() {
        server.close();
        dbms.shutdown();
    }

    @Before
    public void before() {
        server.clear();
        try (Transaction tx = sysDb.beginTx()) {
            tx.findNodes(QDRANT_LABEL).forEachRemaining(n -> n.delete());
            tx.commit();
        }
    }

    @Test
    public void configureStoresTheDatabase() {
        configure(KEY, DEFAULT_DATABASE_NAME, "secret-default");

        try (Transaction tx = sysDb.beginTx()) {
            Node node = tx.findNode(QDRANT_LABEL, "name", KEY);
            assertEquals(DEFAULT_DATABASE_NAME, node.getProperty("database"));
        }
    }

    @Test
    public void configIsUsableFromItsOwnDatabase() {
        configure(KEY, DEFAULT_DATABASE_NAME, "secret-default");

        assertEquals("Bearer secret-default", infoSent().header("Authorization"));
    }

    @Test
    public void configOfAnotherDatabaseIsNotUsed() {
        createConfig(KEY, OTHER_DB, "secret-other");

        assertThrows(Exception.class, () -> testCall(db, QDRANT_INFO, map("hostOrKey", KEY), r -> {}));
        assertEquals(List.of(), server.getRequests());
    }

    @Test
    public void sameKeyForTwoDatabasesUsesTheOneOfTheCurrentDatabase() {
        createConfig(KEY, OTHER_DB, "secret-other");
        configure(KEY, DEFAULT_DATABASE_NAME, "secret-default");

        assertEquals("Bearer secret-default", infoSent().header("Authorization"));
    }

    @Test
    public void configuringADatabaseDoesNotOverwriteAnotherOne() {
        createConfig(KEY, OTHER_DB, "secret-other");
        configure(KEY, DEFAULT_DATABASE_NAME, "secret-default");
        configure(KEY, DEFAULT_DATABASE_NAME, "secret-default-2");

        try (Transaction tx = sysDb.beginTx()) {
            List<Node> nodes = tx.findNodes(QDRANT_LABEL, "name", KEY).stream().toList();
            assertEquals(2, nodes.size());
            Node other = nodes.stream().filter(n -> OTHER_DB.equals(n.getProperty("database"))).findFirst().orElseThrow();
            assertEquals("\"secret-other\"", other.getProperty("credentials"));
        }
        assertEquals("Bearer secret-default-2", infoSent().header("Authorization"));
    }

    private static void configure(String key, String database, String credentials) {
        sysDb.executeTransactionally("CALL apoc.vectordb.configure($type, $key, $db, $conf)",
                map("type", QDRANT.toString(), "key", key, "db", database,
                        "conf", map("host", url, "credentials", credentials)));
    }

    private static void createConfig(String key, String database, String credentials) {
        try (Transaction tx = sysDb.beginTx()) {
            Node node = tx.createNode(QDRANT_LABEL);
            node.setProperty("name", key);
            node.setProperty("database", database);
            node.setProperty("host", url);
            node.setProperty("credentials", "\"" + credentials + "\"");
            tx.commit();
        }
    }

    private static RecordedRequest infoSent() {
        server.clear();
        testCall(db, QDRANT_INFO, map("hostOrKey", KEY), r -> assertEquals(Map.of(), r.get("value")));
        List<RecordedRequest> requests = server.getRequests();
        assertEquals(1, requests.size());
        return requests.get(0);
    }
}
