package io.github.yasaswinivardhireddy.weighbridge.analysis;

import io.github.yasaswinivardhireddy.weighbridge.catalog.Catalog;
import io.github.yasaswinivardhireddy.weighbridge.catalog.Column;
import io.github.yasaswinivardhireddy.weighbridge.catalog.ColumnType;
import io.github.yasaswinivardhireddy.weighbridge.catalog.TableInfo;
import java.time.LocalDate;
import java.util.List;
import org.apache.calcite.DataContext;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rel.type.RelDataTypeSystemImpl;
import org.apache.calcite.schema.ScannableTable;
import org.apache.calcite.schema.impl.AbstractSchema;
import org.apache.calcite.schema.impl.AbstractTable;
import org.apache.calcite.sql.type.SqlTypeName;

/** Presents the catalog to Calcite. */
final class CatalogSchema {

    /** BIGNUMERIC needs more digits than Calcite allows by default. */
    static final RelDataTypeSystemImpl TYPES = new RelDataTypeSystemImpl() {
        @Override
        public int getMaxPrecision(SqlTypeName type) {
            return type == SqlTypeName.DECIMAL ? 76 : super.getMaxPrecision(type);
        }

        @Override
        public int getMaxScale(SqlTypeName type) {
            return type == SqlTypeName.DECIMAL ? 38 : super.getMaxScale(type);
        }
    };

    private CatalogSchema() {
    }

    static CalciteSchema of(Catalog catalog) {
        CalciteSchema root = CalciteSchema.createRootSchema(false);
        CalciteSchema project = root.add(catalog.project(), new AbstractSchema());
        for (TableInfo table : catalog.tables()) {
            dataset(root, table.dataset()).add(table.name(), new CatalogTable(table));
            dataset(project, table.dataset()).add(table.name(), new CatalogTable(table));
        }
        // BigQuery's names for the types Calcite knows by their standard names, as used in CAST.
        for (ColumnType type : ColumnType.values()) {
            root.add(type.name(), (RelDataTypeFactory factory) -> sqlType(factory, type));
        }
        return root;
    }

    private static CalciteSchema dataset(CalciteSchema parent, String name) {
        CalciteSchema existing = parent.getSubSchema(name, false);
        return existing != null ? existing : parent.add(name, new AbstractSchema());
    }

    private static RelDataType sqlType(RelDataTypeFactory factory, ColumnType type) {
        return switch (type) {
            case BOOL -> factory.createSqlType(SqlTypeName.BOOLEAN);
            case INT64 -> factory.createSqlType(SqlTypeName.BIGINT);
            case FLOAT64 -> factory.createSqlType(SqlTypeName.DOUBLE);
            case DATE -> factory.createSqlType(SqlTypeName.DATE);
            case DATETIME -> factory.createSqlType(SqlTypeName.TIMESTAMP);
            case TIME -> factory.createSqlType(SqlTypeName.TIME);
            case TIMESTAMP -> factory.createSqlType(SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE);
            case NUMERIC -> factory.createSqlType(SqlTypeName.DECIMAL, 38, 9);
            case BIGNUMERIC -> factory.createSqlType(SqlTypeName.DECIMAL, 76, 38);
            case STRING -> factory.createSqlType(SqlTypeName.VARCHAR);
            case BYTES -> factory.createSqlType(SqlTypeName.VARBINARY);
        };
    }

    /** A table whose rows can be read during planning when the catalog holds them. */
    static final class CatalogTable extends AbstractTable implements ScannableTable {

        final TableInfo info;

        CatalogTable(TableInfo info) {
            this.info = info;
        }

        @Override
        public RelDataType getRowType(RelDataTypeFactory factory) {
            RelDataTypeFactory.Builder builder = factory.builder();
            for (Column column : info.columns()) {
                builder.add(column.name(), factory.createTypeWithNullability(sqlType(factory, column.type()), true));
            }
            return builder.build();
        }

        @Override
        public Enumerable<Object[]> scan(DataContext context) {
            List<Object[]> rows = info.values().stream().map(CatalogTable::internal).toList();
            return Linq4j.asEnumerable(rows);
        }

        /** Calcite represents a DATE as the number of days since 1970. */
        private static Object[] internal(Object[] row) {
            Object[] copy = row.clone();
            for (int i = 0; i < copy.length; i++) {
                if (copy[i] instanceof LocalDate day) {
                    copy[i] = (int) day.toEpochDay();
                }
            }
            return copy;
        }
    }
}
