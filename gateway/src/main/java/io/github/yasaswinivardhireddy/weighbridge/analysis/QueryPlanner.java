package io.github.yasaswinivardhireddy.weighbridge.analysis;

import io.github.yasaswinivardhireddy.weighbridge.catalog.Catalog;
import java.util.List;
import java.util.Locale;
import java.util.Properties;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.calcite.config.CalciteConnectionConfigImpl;
import org.apache.calcite.config.CalciteConnectionProperty;
import org.apache.calcite.config.Lex;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.RelOptRule;
import org.apache.calcite.plan.hep.HepPlanner;
import org.apache.calcite.plan.hep.HepProgram;
import org.apache.calcite.prepare.CalciteCatalogReader;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.RelFactories;
import org.apache.calcite.rel.rules.CoreRules;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.runtime.CalciteContextException;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlOperatorTable;
import org.apache.calcite.sql.fun.SqlLibrary;
import org.apache.calcite.sql.fun.SqlLibraryOperatorTableFactory;
import org.apache.calcite.sql.parser.SqlAbstractParserImpl;
import org.apache.calcite.sql.parser.SqlParseException;
import org.apache.calcite.sql.parser.SqlParser;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.calcite.sql.parser.babel.SqlBabelParserImpl;
import org.apache.calcite.sql.util.SqlOperatorTables;
import org.apache.calcite.sql.validate.SqlConformanceEnum;
import org.apache.calcite.sql.validate.SqlValidator;
import org.apache.calcite.sql.validate.SqlValidatorUtil;
import org.apache.calcite.sql2rel.RelDecorrelator;
import org.apache.calcite.sql2rel.SqlToRelConverter;
import org.apache.calcite.sql2rel.StandardConvertletTable;

/** Turns BigQuery SQL into a relational plan in which every filter sits as close as possible to the table it limits. */
final class QueryPlanner {

    /**
     * @param sql       the text that was planned: the input, with some column names quoted
     * @param complete  the plan as written, in which every column that the query mentions is still visible
     * @param optimized the plan with filters pushed down to the scans
     */
    record Plan(String sql, RelNode complete, RelNode optimized, TableReferences references) {
    }

    private static final SqlParser.Config PARSER = SqlParser.config()
            .withLex(Lex.BIG_QUERY)
            .withConformance(SqlConformanceEnum.BIG_QUERY)
            .withParserFactory(SqlBabelParserImpl.FACTORY)
            .withIdentifierMaxLength(1024);

    private static final SqlOperatorTable FUNCTIONS =
            SqlLibraryOperatorTableFactory.INSTANCE.getOperatorTable(SqlLibrary.STANDARD, SqlLibrary.BIG_QUERY);

    private static final RelOptRule[] REMOVE_SUBQUERIES = {
        CoreRules.FILTER_SUB_QUERY_TO_CORRELATE,
        CoreRules.PROJECT_SUB_QUERY_TO_CORRELATE,
        CoreRules.JOIN_SUB_QUERY_TO_CORRELATE,
    };

    private static final RelOptRule[] PUSH_FILTERS_DOWN = {
        CoreRules.FILTER_INTO_JOIN,
        CoreRules.JOIN_CONDITION_PUSH,
        CoreRules.FILTER_PROJECT_TRANSPOSE,
        CoreRules.FILTER_AGGREGATE_TRANSPOSE,
        CoreRules.FILTER_SET_OP_TRANSPOSE,
        CoreRules.FILTER_MERGE,
        CoreRules.PROJECT_MERGE,
    };

    /** BigQuery's reserved keywords. Any other word is a legal column name, even if Calcite reserves it. */
    private static final Set<String> RESERVED = Set.of(("ALL AND ANY ARRAY AS ASC ASSERT_ROWS_MODIFIED AT BETWEEN BY "
            + "CASE CAST COLLATE CONTAINS CREATE CROSS CUBE CURRENT DEFAULT DEFINE DESC DISTINCT ELSE END ENUM ESCAPE "
            + "EXCEPT EXCLUDE EXISTS EXTRACT FALSE FETCH FOLLOWING FOR FROM FULL GROUP GROUPING GROUPS HASH HAVING IF "
            + "IGNORE IN INNER INTERSECT INTERVAL INTO IS JOIN LATERAL LEFT LIKE LIMIT LOOKUP MERGE NATURAL NEW NO NOT "
            + "NULL NULLS OF ON OR ORDER OUTER OVER PARTITION PRECEDING PROTO QUALIFY RANGE RECURSIVE RESPECT RIGHT "
            + "ROLLUP ROWS SELECT SET SOME STRUCT TABLESAMPLE THEN TO TREAT TRUE UNBOUNDED UNION UNNEST USING WHEN "
            + "WHERE WINDOW WITH WITHIN").split(" "));

    private static final SqlAbstractParserImpl.Metadata KEYWORDS = SqlParser.create("", PARSER).getMetadata();
    /** Strings, quoted names, words that introduce something, and plain words. Only the last kind can be a column. */
    private static final Pattern TOKEN = Pattern.compile("'(?:[^'\\\\]|\\\\.)*'|\"(?:[^\"\\\\]|\\\\.)*\"|`[^`]*`"
            + "|\\w+(?=\\s*['\"(])|(?<word>[A-Za-z_]\\w*)");
    private static final int MAX_QUOTED_WORDS = 200;

    private final CalciteSchema schema;

    QueryPlanner(Catalog catalog) {
        this.schema = CatalogSchema.of(catalog);
    }

    Plan plan(String sql) {
        Parsed parsed = parse(sql);
        TableReferences references = TableReferences.tag(parsed.query);
        JavaTypeFactoryImpl types = new JavaTypeFactoryImpl(CatalogSchema.TYPES);
        Properties properties = new Properties();
        properties.setProperty(CalciteConnectionProperty.CASE_SENSITIVE.camelName(), "false");
        CalciteCatalogReader reader =
                new CalciteCatalogReader(schema, List.of(), types, new CalciteConnectionConfigImpl(properties));
        SqlValidator validator = SqlValidatorUtil.newValidator(SqlOperatorTables.chain(FUNCTIONS, reader), reader, types,
                SqlValidator.Config.DEFAULT
                        .withConformance(SqlConformanceEnum.BIG_QUERY)
                        .withIdentifierExpansion(true)
                        .withLenientOperatorLookup(true));
        try {
            SqlNode validated = validator.validate(parsed.query);
            RelOptCluster cluster =
                    RelOptCluster.create(new HepPlanner(HepProgram.builder().build()), new RexBuilder(types));
            RelNode plan = new SqlToRelConverter((type, query, path, view) -> {
                throw new UnsupportedOperationException("views are read from BigQuery as tables");
            }, validator, reader, cluster, StandardConvertletTable.INSTANCE, SqlToRelConverter.config()
                    .withExpand(false)
                    .withHintStrategyTable(TableReferences.HINTS)).convertQuery(validated, false, true).rel;
            RelNode joined = RelDecorrelator.decorrelateQuery(apply(plan, REMOVE_SUBQUERIES),
                    RelFactories.LOGICAL_BUILDER.create(cluster, reader));
            return new Plan(parsed.sql, plan, apply(joined, PUSH_FILTERS_DOWN), references);
        } catch (CalciteContextException e) {
            throw new InvalidQueryException("Line %d, column %d: %s".formatted(e.getPosLine(), e.getPosColumn(),
                    e.getCause() == null ? e.getMessage() : e.getCause().getMessage()));
        }
    }

    private static RelNode apply(RelNode plan, RelOptRule... rules) {
        HepPlanner planner = new HepPlanner(HepProgram.builder().addRuleCollection(List.of(rules)).build());
        planner.setRoot(plan);
        return planner.findBestExp();
    }

    private record Parsed(String sql, SqlNode query) {
    }

    /**
     * Parses the query. Calcite reserves words such as DATE and VALUE that BigQuery allows as column names, so when
     * parsing stops at one of those, it is quoted and parsing starts again.
     */
    private static Parsed parse(String sql) {
        String text = sql;
        SqlParseException first = null;
        for (int i = 0; i < MAX_QUOTED_WORDS; i++) {
            try {
                SqlNode query = SqlParser.create(text, PARSER).parseQuery();
                if (!query.isA(SqlKind.QUERY)) {
                    throw new InvalidQueryException("Only SELECT queries can run through the gateway, not "
                            + query.getKind().sql.toUpperCase(Locale.ROOT));
                }
                return new Parsed(text, BigQueryForms.replaceIn(query));
            } catch (SqlParseException e) {
                first = first == null ? e : first;
                String quoted = quoteWordNear(text, e.getPos());
                if (quoted == null) {
                    break;
                }
                text = quoted;
            }
        }
        throw new InvalidQueryException(first.getMessage().lines().findFirst().orElse("The query cannot be parsed"));
    }

    /**
     * Quotes the word that stopped the parser. The error can point at the word itself, at the one before it, or up to
     * two words after it. Words used as a function or as a literal prefix, as in DATE '2026-01-01', are left alone.
     */
    private static String quoteWordNear(String text, SqlParserPos position) {
        if (position == null) {
            return null;
        }
        int offset = SourceText.offset(text, position.getLineNum(), position.getColumnNum());
        String quotedBefore = null;
        int tokensAfter = 0;
        for (Matcher token = TOKEN.matcher(text); token.find() && tokensAfter < 3;) {
            String word = token.group("word");
            String quoted = word != null && isOnlyReservedByCalcite(word)
                    ? text.substring(0, token.start()) + "`" + word + "`" + text.substring(token.end()) : null;
            if (token.start() < offset) {
                quotedBefore = quoted;
            } else if (quoted != null) {
                return quoted;
            } else {
                tokensAfter++;
            }
        }
        return quotedBefore;
    }

    private static boolean isOnlyReservedByCalcite(String word) {
        String upper = word.toUpperCase(Locale.ROOT);
        return KEYWORDS.isReservedWord(upper) && !RESERVED.contains(upper);
    }
}
