package io.github.yasaswinivardhireddy.weighbridge.analysis;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import org.apache.calcite.rel.core.TableScan;
import org.apache.calcite.rel.hint.HintPredicates;
import org.apache.calcite.rel.hint.HintStrategyTable;
import org.apache.calcite.rel.hint.RelHint;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlHint;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlJoin;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlLiteral;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlNodeList;
import org.apache.calcite.sql.SqlSelect;
import org.apache.calcite.sql.SqlTableRef;
import org.apache.calcite.sql.SqlWith;
import org.apache.calcite.sql.SqlWithItem;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.calcite.sql.util.SqlBasicVisitor;

/**
 * Numbers every table reference in the parsed query and attaches the number as a hint. Planning keeps hints, so each
 * scan in the final plan can be traced back to the exact piece of text it came from.
 */
final class TableReferences extends SqlBasicVisitor<Void> {

    static final HintStrategyTable HINTS =
            HintStrategyTable.builder().hintStrategy("REF", HintPredicates.TABLE_SCAN).build();

    /** Where a reference is in the text, and the alias to add if its text is replaced (null when it has one). */
    record Reference(SqlParserPos position, String impliedAlias) {
    }

    private final List<Reference> references = new ArrayList<>();
    private final Deque<Set<String>> commonTables = new ArrayDeque<>();
    private boolean selectStar;

    static TableReferences tag(SqlNode query) {
        TableReferences visitor = new TableReferences();
        query.accept(visitor);
        return visitor;
    }

    static int idOf(TableScan scan) {
        for (RelHint hint : scan.getHints()) {
            if (hint.hintName.equals("REF")) {
                return Integer.parseInt(hint.listOptions.get(0));
            }
        }
        throw new IllegalStateException("untagged scan of " + scan.getTable().getQualifiedName());
    }

    Reference get(int id) {
        return references.get(id);
    }

    boolean hasSelectStar() {
        return selectStar;
    }

    @Override
    public Void visit(SqlCall call) {
        if (call instanceof SqlWith with) {
            Set<String> names = new HashSet<>();
            commonTables.push(names);
            for (SqlNode node : with.withList) {
                SqlWithItem item = (SqlWithItem) node;
                if (item.recursive.booleanValue()) {
                    names.add(lower(item.name));
                }
                item.query.accept(this);
                names.add(lower(item.name));
            }
            with.body.accept(this);
            commonTables.pop();
            return null;
        }
        if (call instanceof SqlSelect select) {
            for (SqlNode item : select.getSelectList()) {
                selectStar |= item.getKind() == SqlKind.IDENTIFIER && ((SqlIdentifier) item).isStar();
            }
            if (select.getFrom() != null) {
                select.setFrom(tagTables(select.getFrom()));
            }
        }
        return super.visit(call);
    }

    private SqlNode tagTables(SqlNode from) {
        if (from instanceof SqlIdentifier name) {
            return reference(name, name.names.get(name.names.size() - 1));
        }
        if (from instanceof SqlJoin join) {
            join.setLeft(tagTables(join.getLeft()));
            join.setRight(tagTables(join.getRight()));
        } else if (from.getKind() == SqlKind.AS && ((SqlCall) from).operand(0) instanceof SqlIdentifier name) {
            ((SqlCall) from).setOperand(0, reference(name, null));
        }
        return from;
    }

    private SqlNode reference(SqlIdentifier name, String impliedAlias) {
        if (name.isSimple() && commonTables.stream().anyMatch(names -> names.contains(lower(name)))) {
            return name;
        }
        SqlParserPos none = SqlParserPos.ZERO;
        SqlNode id = SqlLiteral.createCharString(Integer.toString(references.size()), none);
        SqlHint hint = new SqlHint(none, new SqlIdentifier("REF", none), new SqlNodeList(List.of(id), none),
                SqlHint.HintOptionFormat.LITERAL_LIST);
        references.add(new Reference(name.getParserPosition(), impliedAlias));
        return new SqlTableRef(name.getParserPosition(), name, new SqlNodeList(List.of(hint), none));
    }

    private static String lower(SqlIdentifier name) {
        return name.getSimple().toLowerCase(Locale.ROOT);
    }
}
