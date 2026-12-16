package apoc.vectordb;

import apoc.Extended;
import apoc.ExtendedSystemPropertyKeys;
import apoc.SystemPropertyKeys;
import apoc.util.SystemDbUtil;
import apoc.util.Util;
import org.neo4j.graphdb.GraphDatabaseService;
import org.neo4j.graphdb.Label;
import org.neo4j.graphdb.Node;
import org.neo4j.graphdb.ResourceIterator;
import org.neo4j.graphdb.Transaction;
import org.neo4j.kernel.api.procedure.SystemProcedure;
import org.neo4j.procedure.Admin;
import org.neo4j.procedure.Context;
import org.neo4j.procedure.Description;
import org.neo4j.procedure.Name;
import org.neo4j.procedure.Procedure;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Stream;

import static apoc.util.SystemDbUtil.withSystemDb;
import static apoc.vectordb.VectorEmbeddingConfig.MAPPING_KEY;

/**
 * Administration of the configs stored via `apoc.vectordb.configure`
 */
@Extended
public class VectorDbConfig {

    @Context
    public GraphDatabaseService db;

    /**
     * Credentials are never part of the result
     */
    public record ConfigInfo(String vectorName, String configKey, String database, String host,
                             boolean credentialsStored, Map<String, Object> mapping) {}

    @Admin
    @SystemProcedure
    @Procedure(name = "apoc.vectordb.configure.show")
    @Description("apoc.vectordb.configure.show(databaseName) - Lists the configs stored via `apoc.vectordb.configure`, without credentials. " +
            "If `databaseName` is given, only the configs of that database are returned. Configs not bound to a database have a null `database`")
    public Stream<ConfigInfo> show(@Name(value = "databaseName", defaultValue = "") String databaseName) {
        SystemDbUtil.checkInSystemDb(db);
        String filterDb = databaseName == null || databaseName.isEmpty() ? null : databaseName;

        Function<Transaction, List<ConfigInfo>> action = tx -> {
            List<ConfigInfo> result = new ArrayList<>();
            for (VectorDbHandler.Type type : VectorDbHandler.Type.values()) {
                try (ResourceIterator<Node> nodes = tx.findNodes(Label.label(type.get().getLabel()))) {
                    nodes.stream()
                            .filter(n -> filterDb == null
                                    || filterDb.equals(n.getProperty(SystemPropertyKeys.database.name(), null)))
                            .map(n -> toInfo(type, n))
                            .forEach(result::add);
                }
            }
            return result;
        };
        return withSystemDb(action).stream();
    }

    @Admin
    @SystemProcedure
    @Procedure(name = "apoc.vectordb.configure.drop")
    @Description("apoc.vectordb.configure.drop(vectorName, configKey, databaseName) - Removes the config stored via `apoc.vectordb.configure` " +
            "for the given database, and returns it. With `databaseName` null, removes the config not bound to a database")
    public Stream<ConfigInfo> drop(@Name("vectorName") String vectorName,
                                   @Name("configKey") String configKey,
                                   @Name("databaseName") String databaseName) {
        SystemDbUtil.checkInSystemLeader(db);

        VectorDbHandler.Type type = VectorDbHandler.Type.valueOf(vectorName.toUpperCase());
        Label label = Label.label(type.get().getLabel());

        Function<Transaction, List<ConfigInfo>> action = tx -> {
            List<ConfigInfo> dropped = new ArrayList<>();
            try (ResourceIterator<Node> nodes = tx.findNodes(label, SystemPropertyKeys.name.name(), configKey)) {
                nodes.stream()
                        .filter(n -> {
                            Object nodeDb = n.getProperty(SystemPropertyKeys.database.name(), null);
                            return databaseName == null ? nodeDb == null : databaseName.equals(nodeDb);
                        })
                        .toList()
                        .forEach(n -> {
                            dropped.add(toInfo(type, n));
                            n.delete();
                        });
            }
            return dropped;
        };
        return withSystemDb(action).stream();
    }

    private static ConfigInfo toInfo(VectorDbHandler.Type type, Node node) {
        Object mapping = node.getProperty(MAPPING_KEY, null);
        return new ConfigInfo(
                type.name(),
                (String) node.getProperty(SystemPropertyKeys.name.name(), null),
                (String) node.getProperty(SystemPropertyKeys.database.name(), null),
                (String) node.getProperty(ExtendedSystemPropertyKeys.host.name(), null),
                node.hasProperty(ExtendedSystemPropertyKeys.credentials.name()),
                mapping == null ? null : Util.fromJson((String) mapping, Map.class));
    }
}
