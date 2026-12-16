package apoc.vectordb;

import apoc.util.Neo4jContainerExtension;
import apoc.util.TestContainerUtil.ApocPackage;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;
import org.neo4j.driver.Driver;
import org.neo4j.driver.Session;
import org.neo4j.driver.SessionConfig;
import org.neo4j.driver.exceptions.ClientException;

import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static apoc.util.TestContainerUtil.createEnterpriseDB;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.neo4j.configuration.GraphDatabaseSettings.SYSTEM_DATABASE_NAME;

/**
 * The stored host is the HTTP port of the Neo4j container itself, so a call that uses a stored config
 * reaches it (and is rejected by it), while a call without a usable stored config never leaves the procedure.
 */
public class VectorDbMultiDbTest {
    private static final String DB_ONE = "dbone";
    private static final String DB_TWO = "dbtwo";
    private static final String ALIAS = "dbonealias";
    private static final String KEY = "shared-key";
    private static final String REACHED_STORED_HOST = "Neo.ClientError.Request.Invalid";
    private static final String INFO = "CALL apoc.vectordb.qdrant.info($key, 'demo-collection', {})";

    private static Neo4jContainerExtension neo4jContainer;
    private static Driver driver;

    @BeforeClass
    public static void setUp() {
        neo4jContainer = createEnterpriseDB(List.of(ApocPackage.EXTENDED), true);
        neo4jContainer.start();
        driver = neo4jContainer.getDriver();

        try (Session sys = driver.session(SessionConfig.forDatabase(SYSTEM_DATABASE_NAME))) {
            Stream.of(DB_ONE, DB_TWO).forEach(db -> sys.run("CREATE DATABASE " + db + " WAIT").consume());
            sys.run("CREATE ALIAS " + ALIAS + " FOR DATABASE " + DB_ONE).consume();
        }
    }

    @AfterClass
    public static void tearDown() {
        neo4jContainer.close();
    }

    @Test
    public void configIsOnlyUsedFromTheDatabaseItWasConfiguredFor() {
        configure(KEY, DB_ONE);

        String fromOwnDb = infoError(DB_ONE, KEY);
        String fromOtherDb = infoError(DB_TWO, KEY);

        assertTrue(fromOwnDb, fromOwnDb.contains(REACHED_STORED_HOST));
        assertFalse(fromOtherDb, fromOtherDb.contains(REACHED_STORED_HOST));
    }

    @Test
    public void configForAnAliasIsBoundToTheTargetDatabase() {
        configure("alias-key", ALIAS);

        assertTrue(infoError(DB_ONE, "alias-key").contains(REACHED_STORED_HOST));
        assertFalse(infoError(DB_TWO, "alias-key").contains(REACHED_STORED_HOST));
    }

    @Test
    public void sameKeyCanBeConfiguredForTwoDatabases() {
        configure("two-dbs-key", DB_ONE);
        configure("two-dbs-key", DB_TWO);

        assertTrue(infoError(DB_ONE, "two-dbs-key").contains(REACHED_STORED_HOST));
        assertTrue(infoError(DB_TWO, "two-dbs-key").contains(REACHED_STORED_HOST));
    }

    private static void configure(String key, String database) {
        try (Session sys = driver.session(SessionConfig.forDatabase(SYSTEM_DATABASE_NAME))) {
            sys.run("CALL apoc.vectordb.configure('QDRANT', $key, $db, {host: 'http://localhost:7474', credentials: 'dummy'})",
                    Map.of("key", key, "db", database)).consume();
        }
    }

    private static String infoError(String database, String key) {
        try (Session session = driver.session(SessionConfig.forDatabase(database))) {
            ClientException e = assertThrows(ClientException.class, () -> session.run(INFO, Map.of("key", key)).consume());
            return e.getMessage();
        }
    }
}
