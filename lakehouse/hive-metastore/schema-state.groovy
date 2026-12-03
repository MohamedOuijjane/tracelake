// Uses Groovy and PostgreSQL JDBC already bundled in the pinned Hive image.
// Credentials stay in the process environment and are never printed.
import java.sql.DriverManager

def env = System.getenv()
Class.forName('org.postgresql.Driver')
def properties = new Properties()
properties.setProperty('user', env.HIVE_DB_USER)
properties.setProperty('password', env.HIVE_DB_PASSWORD)
def connection = DriverManager.getConnection(
    "jdbc:postgresql://${env.HIVE_DB_HOST ?: 'metastore-db'}:5432/${env.HIVE_DB_NAME}", properties)
try {
    def statement = connection.createStatement()
    try {
        def objects = statement.executeQuery("SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='public' AND c.relkind IN ('r','p','v','m','f','S')")
        objects.next()
        def empty = objects.getLong(1) == 0
        objects.close()
        if (empty) {
            println 'empty'
        } else {
            def version = statement.executeQuery('SELECT "SCHEMA_VERSION" FROM public."VERSION"')
            if (!version.next() || version.getString(1) != '3.1.0' || version.next()) {
                throw new IllegalStateException('Refusing incompatible metadata schema; expected Hive 3.1.0 schema for Hive 3.1.3')
            }
            version.close()
            println 'current'
        }
    } finally { statement.close() }
} finally { connection.close() }
