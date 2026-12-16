package apoc.vectordb;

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
import java.util.stream.Collectors;

import static apoc.util.MapUtil.map;
import static apoc.util.TestUtil.testResult;
import static apoc.vectordb.VectorDbHandler.Type.QDRANT;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.neo4j.configuration.GraphDatabaseSettings.DEFAULT_DATABASE_NAME;
import static org.neo4j.configuration.GraphDatabaseSettings.SYSTEM_DATABASE_NAME;

public class VectorDbConfigTest {
    private static final Label QDRANT_LABEL = Label.label(QDRANT.get().getLabel());
    private static final String OTHER_DB = "otherdb";

    @ClassRule
    public static TemporaryFolder storeDir = new TemporaryFolder();

    private static DatabaseManagementService dbms;
    private static GraphDatabaseService sysDb;

    @BeforeClass
    public static void setUp() {
        dbms = new TestDatabaseManagementServiceBuilder(storeDir.getRoot().toPath()).build();
        sysDb = dbms.database(SYSTEM_DATABASE_NAME);
        TestUtil.registerProcedure(dbms.database(DEFAULT_DATABASE_NAME), VectorDb.class, VectorDbConfig.class);
    }

    @AfterClass
    public static void tearDown() {
        dbms.shutdown();
    }

    @Before
    public void before() {
        try (Transaction tx = sysDb.beginTx()) {
            tx.findNodes(QDRANT_LABEL).forEachRemaining(Node::delete);
            tx.commit();
        }
        sysDb.executeTransactionally("CALL apoc.vectordb.configure('QDRANT', 'key1', $db, {host: 'http://one:6333', credentials: 'secret', mapping: {nodeLabel: 'Test'}})",
                map("db", DEFAULT_DATABASE_NAME));
        createNode("key1", OTHER_DB, "http://other:6333");
        createNode("key1", null, "http://legacy:6333");
    }

    @Test
    public void showListsAllConfigsWithoutCredentials() {
        List<Map<String, Object>> rows = rows("CALL apoc.vectordb.configure.show()", map());

        assertEquals(3, rows.size());
        rows.forEach(r -> assertFalse(r.toString().contains("secret")));
        Map<String, Object> own = row(rows, DEFAULT_DATABASE_NAME);
        assertEquals("QDRANT", own.get("vectorName"));
        assertEquals("key1", own.get("configKey"));
        assertEquals("http://one:6333", own.get("host"));
        assertEquals(true, own.get("credentialsStored"));
        assertEquals(Map.of("nodeLabel", "Test"), own.get("mapping"));
        assertEquals(false, row(rows, OTHER_DB).get("credentialsStored"));
        assertEquals("http://legacy:6333", row(rows, null).get("host"));
    }

    @Test
    public void showFiltersByDatabase() {
        List<Map<String, Object>> rows = rows("CALL apoc.vectordb.configure.show($db)", map("db", OTHER_DB));

        assertEquals(1, rows.size());
        assertEquals("http://other:6333", rows.get(0).get("host"));
    }

    @Test
    public void dropRemovesOnlyTheConfigOfTheGivenDatabase() {
        List<Map<String, Object>> dropped = rows("CALL apoc.vectordb.configure.drop('qdrant', 'key1', $db)", map("db", OTHER_DB));

        assertEquals(1, dropped.size());
        assertEquals(OTHER_DB, dropped.get(0).get("database"));
        assertEquals(2, rows("CALL apoc.vectordb.configure.show()", map()).size());
        assertEquals(1, rows("CALL apoc.vectordb.configure.show($db)", map("db", DEFAULT_DATABASE_NAME)).size());
    }

    @Test
    public void dropWithNullDatabaseRemovesOnlyTheUnboundConfig() {
        List<Map<String, Object>> dropped = rows("CALL apoc.vectordb.configure.drop('QDRANT', 'key1', null)", map());

        assertEquals(1, dropped.size());
        assertEquals("http://legacy:6333", dropped.get(0).get("host"));
        assertEquals(2, rows("CALL apoc.vectordb.configure.show()", map()).size());
    }

    @Test
    public void dropOfUnknownConfigDoesNothing() {
        assertTrue(rows("CALL apoc.vectordb.configure.drop('QDRANT', 'unknown', $db)", map("db", OTHER_DB)).isEmpty());
        assertEquals(3, rows("CALL apoc.vectordb.configure.show()", map()).size());
    }

    private static Map<String, Object> row(List<Map<String, Object>> rows, String database) {
        return rows.stream()
                .filter(r -> java.util.Objects.equals(database, r.get("database")))
                .findFirst()
                .orElse(null);
    }

    private static List<Map<String, Object>> rows(String query, Map<String, Object> params) {
        List<Map<String, Object>> result = new java.util.ArrayList<>();
        testResult(sysDb, query, params, r -> r.stream().collect(Collectors.toCollection(() -> result)));
        return result;
    }

    private static void createNode(String key, String database, String host) {
        try (Transaction tx = sysDb.beginTx()) {
            Node node = tx.createNode(QDRANT_LABEL);
            node.setProperty("name", key);
            node.setProperty("host", host);
            if (database != null) {
                node.setProperty("database", database);
            }
            tx.commit();
        }
    }
}
