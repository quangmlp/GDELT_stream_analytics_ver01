package gdelt.storage;

import java.util.Map;
import org.apache.iceberg.spark.CommitMetadata;
import org.apache.spark.sql.SparkSession;

/** Only bridges the supported Iceberg SQL commit-metadata API; no transaction logic. */
public final class Commit {
    private Commit() {}
    public static void execute(SparkSession spark, String sql, Map<String, String> properties) {
        CommitMetadata.withCommitProperties(properties, () -> {
            spark.sql(sql).collectAsList();
            return 0;
        }, RuntimeException.class);
    }
}
