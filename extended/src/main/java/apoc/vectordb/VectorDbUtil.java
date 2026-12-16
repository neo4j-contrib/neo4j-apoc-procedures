package apoc.vectordb;


import apoc.ExtendedSystemPropertyKeys;
import apoc.SystemPropertyKeys;
import apoc.util.CollectionUtils;
import apoc.util.CredentialEndpointGuard;
import apoc.util.ExtendedMapUtils;
import apoc.util.Util;
import org.apache.commons.lang3.StringUtils;
import org.neo4j.graphdb.Label;
import org.neo4j.graphdb.Node;
import org.neo4j.graphdb.Relationship;
import org.neo4j.graphdb.Result;
import org.neo4j.graphdb.ResourceIterator;
import org.neo4j.graphdb.Transaction;

import java.net.HttpURLConnection;
import java.net.URL;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

import static apoc.ml.RestAPIConfig.BASE_URL_KEY;
import static apoc.ml.RestAPIConfig.BODY_KEY;
import static apoc.ml.RestAPIConfig.ENDPOINT_KEY;
import static apoc.ml.RestAPIConfig.METHOD_KEY;
import static apoc.util.SystemDbUtil.withSystemDb;
import static apoc.vectordb.VectorEmbeddingConfig.FIELDS_KEY;
import static apoc.vectordb.VectorEmbeddingConfig.MAPPING_KEY;
import static apoc.vectordb.VectorEmbeddingConfig.METADATA_KEY;
import static apoc.vectordb.VectorMappingConfig.MODE_KEY;
import static apoc.vectordb.VectorMappingConfig.MappingMode.READ_ONLY;
import static apoc.vectordb.VectorMappingConfig.NO_FIELDS_ERROR_MSG;

public class VectorDbUtil {

    public static final String ERROR_READONLY_MAPPING = "The mapping is not possible with this procedure, as it is read-only.";
    public static final String ERROR_UNSCOPED_CONFIG = "The config `%s` stored via `apoc.vectordb.configure` is not bound to a database. " +
            "Execute `apoc.vectordb.configure` again to bind it to the database where it should be used.";
    public static final String ERROR_UNTRUSTED_ENDPOINT = "The credentials stored via `apoc.vectordb.configure` are only sent to the stored `host`. " +
            "To use a different `endpoint`, pass the host and the credentials explicitly.";

    /**
     * we can configure the endpoint via config map or via hostOrKey parameter,
     * to handle potential endpoint changes.
     * For example, in Qdrant `BASE_URL/collections/COLLECTION_NAME/points` could change in the future.
     */
    public static void getEndpoint(Map<String, Object> config, String endpoint) {
        config.putIfAbsent(ENDPOINT_KEY, endpoint);
    }

    /**
     * Result of `apoc.vectordb.*.get` and `apoc.vectordb.*.query` procedures
     */
    public record EmbeddingResult(
            Object id, Double score, List<Double> vector, Map<String, Object> metadata, String text,
            Node node,
            Relationship rel) {}

    /**
     * Get vector configuration from config. parameter and system db database
     */
    public static Map<String, Object> getCommonVectorDbInfo(
            String hostOrKey, String collection, Map<String, Object> configuration, String templateUrl, VectorDbHandler handler,
            String databaseName) {
        Map<String, Object> config = new HashMap<>(configuration);

        Map<String, Object> systemDbProps = getSystemDbProps(hostOrKey, databaseName, handler);

        String baseUrl = getBaseUrl(hostOrKey, handler, config, systemDbProps);

        getMapping(config, systemDbProps);

        config = getCredentialsFromSystemDb(handler, config, systemDbProps);

        // endpoint creation
        String endpoint = templateUrl.formatted(baseUrl, collection);
        getEndpoint(config, endpoint);

        if (systemDbProps.containsKey(ExtendedSystemPropertyKeys.credentials.name())
                && !CredentialEndpointGuard.isSameOrigin((String) config.get(ENDPOINT_KEY), baseUrl)) {
            throw new RuntimeException(ERROR_UNTRUSTED_ENDPOINT);
        }

        return config;
    }

    /**
     * Retrieve, if exists, the properties stored via `apoc.vectordb.configure` procedure for the given database.
     * A config stored for another database is never returned.
     */
    private static Map<String, Object> getSystemDbProps(String hostOrKey, String databaseName, VectorDbHandler handler) {
        ConfigLookup lookup;
        try {
            Function<Transaction, ConfigLookup> find = transaction -> findConfig(transaction, hostOrKey, databaseName, handler);
            lookup = withSystemDb(find);
        } catch (Exception e) {
            // Fallback in case of null keys/values
            return Map.of();
        }
        if (lookup.unusableLegacy()) {
            throw new RuntimeException(ERROR_UNSCOPED_CONFIG.formatted(hostOrKey));
        }
        return lookup.props();
    }

    private record ConfigLookup(Map<String, Object> props, boolean unusableLegacy) {}

    private static ConfigLookup findConfig(Transaction tx, String hostOrKey, String databaseName, VectorDbHandler handler) {
        Label label = Label.label(handler.getLabel());

        try (ResourceIterator<Node> scoped = tx.findNodes(label, Map.of(
                SystemPropertyKeys.name.name(), hostOrKey,
                SystemPropertyKeys.database.name(), databaseName))) {
            if (scoped.hasNext()) {
                return new ConfigLookup(scoped.next().getAllProperties(), false);
            }
        }

        // configs stored before they were bound to a database
        Node legacy;
        try (ResourceIterator<Node> named = tx.findNodes(label, SystemPropertyKeys.name.name(), hostOrKey)) {
            legacy = named.stream()
                    .filter(n -> !n.hasProperty(SystemPropertyKeys.database.name()))
                    .findFirst()
                    .orElse(null);
        }
        if (legacy == null) {
            return new ConfigLookup(Map.of(), false);
        }
        // with a single user database there is no other database that could use the config
        return onlyOneUserDatabase(tx)
                ? new ConfigLookup(legacy.getAllProperties(), false)
                : new ConfigLookup(Map.of(), true);
    }

    private static boolean onlyOneUserDatabase(Transaction tx) {
        Result result = tx.execute("SHOW DATABASES YIELD name, type WHERE type <> 'system' RETURN count(DISTINCT name) AS count");
        try (result) {
            return ((Number) result.next().get("count")).longValue() == 1L;
        }
    }

    /**
     * Retrieve, if exists, the mapping stored via `apoc.vectordb.configure` procedure or via configuration parameter with key `mapping`
     */
    private static void getMapping(Map<String, Object> config, Map<String, Object> props) {
        Map mappingConfVal = (Map) config.get(MAPPING_KEY);
        if ( ExtendedMapUtils.isEmpty(mappingConfVal) ) {
            String mappingStoreVal = (String) props.get(MAPPING_KEY);
            if (mappingStoreVal != null) {
                config.put( MAPPING_KEY, Util.fromJson(mappingStoreVal, Map.class) );
            }
        }
    }

    private static Map<String, Object> getCredentialsFromSystemDb(VectorDbHandler handler, Map<String, Object> config, Map<String, Object> props) {
        String credentials = (String) props.get(ExtendedSystemPropertyKeys.credentials.name());
        if (credentials != null) {
            Object credentialsObj = Util.fromJson(credentials, Object.class);
            
            config = handler.getCredentials(credentialsObj, config);
        }
        return config;
    }

    private static String getBaseUrl(String hostOrKey, VectorDbHandler handler, Map<String, Object> config, Map<String, Object> props) {
        String url = getUrl(hostOrKey, handler, props);
        config.put(BASE_URL_KEY, url);
        return url;
    }

    private static String getUrl(String hostOrKey, VectorDbHandler handler, Map<String, Object> props) {
        if (props.isEmpty()) {
            return handler.getUrl(hostOrKey);
        }
        return (String) props.get(ExtendedSystemPropertyKeys.host.name());
    }

    public static void setReadOnlyMappingMode(Map<String, Object> configuration) {
        Map<String, Object> mappingConf = (Map<String, Object>) configuration.getOrDefault(MAPPING_KEY, new HashMap<>());
        mappingConf.put(MODE_KEY, READ_ONLY.toString());
    }

    /**
     * The "method" should be "GET", but is null as a workaround.
     * Since with `method: POST` the {@link apoc.util.Util#openUrlConnection(URL, Map)} has a `setChunkedStreamingMode`
     * that makes the request to respond `405: Method Not Allowed` even if {@link HttpURLConnection#getRequestMethod()} is "GET".
     * In any case, by putting `body: null`, the request is still in GET  by default
     */
    public static void methodAndPayloadNull(Map<String, Object> config) {
        config.put(METHOD_KEY, null);
        config.put(BODY_KEY, null);
    }

    public static List addMetadataKeyToFields(Map<String, Object> config) {
        List listFields = (List) config.getOrDefault(FIELDS_KEY, new ArrayList<>());

        Map<String, Object> mapping = (Map<String, Object>) config.get(MAPPING_KEY);

        String metadataKey = mapping == null
                ? null
                : (String) mapping.get(METADATA_KEY);

        if (CollectionUtils.isEmpty(listFields)) {

            if (StringUtils.isEmpty(metadataKey)) {
                throw new RuntimeException(NO_FIELDS_ERROR_MSG);
            }
            listFields.add(metadataKey);
        }

        return listFields;
    }

    /**
     * If the vectorDb is WEAVIATE and endpoint doesn't end with `/vN`, where N is a number,
     * then add `/v1` to the endpoint
     */
    public static String appendVersionUrlIfNeeded(VectorDbHandler.Type type, String host) {
        if (VectorDbHandler.Type.WEAVIATE == type) {
            String regex = ".*(/v\\d+)$";
            if (!host.matches(regex)) {
                host = host + "/v1";
            }
        }
        return host;
    }
}
