package io.github.yasaswinivardhireddy.weighbridge.admin;

import io.github.yasaswinivardhireddy.weighbridge.advisor.LayoutAdvisor;
import io.github.yasaswinivardhireddy.weighbridge.audit.AuditStore;
import io.github.yasaswinivardhireddy.weighbridge.audit.AuditStore.ColumnRead;
import io.github.yasaswinivardhireddy.weighbridge.audit.AuditStore.PastQuery;
import io.github.yasaswinivardhireddy.weighbridge.budget.Budgets;
import io.github.yasaswinivardhireddy.weighbridge.budget.Budgets.Budget;
import io.github.yasaswinivardhireddy.weighbridge.catalog.CatalogService;
import io.github.yasaswinivardhireddy.weighbridge.catalog.TableInfo;
import io.github.yasaswinivardhireddy.weighbridge.common.ApiException;
import io.github.yasaswinivardhireddy.weighbridge.policy.ColumnGrants;
import io.github.yasaswinivardhireddy.weighbridge.policy.ColumnGrants.Grant;
import io.github.yasaswinivardhireddy.weighbridge.security.Caller;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Future;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.PositiveOrZero;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

/** Everything around the queries: tables and their layout, team budgets, column grants and the audit trail. */
@RestController
@RequestMapping("/v1")
class PlatformController {

    private static final int MOST_SCANS = 10_000;

    record TableSummary(String name, long rows, long logicalBytes, int partitions, String partitionedBy,
                        List<String> clusteredBy, List<String> restrictedColumns) {
    }

    record BudgetRequest(@NotNull @PositiveOrZero Long dailyBytes, @NotNull @PositiveOrZero Long perQueryBytes) {
    }

    record GrantRequest(@NotBlank String team, @NotBlank String policyTag, @NotBlank String reason,
                        @NotNull @Future Instant expiresAt) {
    }

    private final CatalogService catalog;
    private final LayoutAdvisor advisor;
    private final AuditStore audit;
    private final Budgets budgets;
    private final ColumnGrants grants;
    private final Clock clock;

    PlatformController(CatalogService catalog, LayoutAdvisor advisor, AuditStore audit, Budgets budgets,
                       ColumnGrants grants, Clock clock) {
        this.catalog = catalog;
        this.advisor = advisor;
        this.audit = audit;
        this.budgets = budgets;
        this.grants = grants;
        this.clock = clock;
    }

    @GetMapping("/tables")
    List<TableSummary> tables() {
        return catalog.analyzer().catalog().tables().stream().map(PlatformController::summary).toList();
    }

    /** Picks up new tables and partitions now instead of at the next scheduled refresh. */
    @PostMapping("/tables/refresh")
    List<TableSummary> refresh() {
        return catalog.refresh().tables().stream().map(PlatformController::summary).toList();
    }

    @GetMapping("/tables/{table}/layout")
    LayoutAdvisor.Advice layout(@PathVariable String table, @RequestParam(defaultValue = "30") @Min(1) @Max(400) int days) {
        TableInfo info = catalog.table(table);
        LocalDate today = LocalDate.now(clock);
        return advisor.advise(info, audit.scansOf(info.qualifiedName(), today.minusDays(days - 1L), today, MOST_SCANS));
    }

    @GetMapping("/teams/{team}/budget")
    Budget budget(@AuthenticationPrincipal Jwt token, @PathVariable String team) {
        Caller caller = Caller.of(token);
        if (!caller.team().equals(team) && !caller.has("admin")) {
            throw new ApiException(HttpStatus.FORBIDDEN, "other_team", "You can only see the budget of your own team.");
        }
        return budgets.find(team, LocalDate.now(clock)).orElseThrow(() ->
                new ApiException(HttpStatus.NOT_FOUND, "no_budget", "Team " + team + " has no budget yet."));
    }

    @PutMapping("/teams/{team}/budget")
    Budget setBudget(@PathVariable String team, @Valid @RequestBody BudgetRequest request) {
        budgets.set(team, request.dailyBytes(), request.perQueryBytes());
        return budgets.find(team, LocalDate.now(clock)).orElseThrow();
    }

    @GetMapping("/grants")
    List<Grant> grants(@RequestParam String team) {
        return grants.active(team);
    }

    @PostMapping("/grants")
    @ResponseStatus(HttpStatus.CREATED)
    Grant grant(@AuthenticationPrincipal Jwt token, @Valid @RequestBody GrantRequest request) {
        Caller steward = Caller.of(token);
        if (steward.team().equals(request.team())) {
            throw new ApiException(HttpStatus.FORBIDDEN, "own_team", "Someone from another team has to approve this.");
        }
        return grants.create(request.team(), request.policyTag(), request.reason(), steward.user(), request.expiresAt());
    }

    @DeleteMapping("/grants/{id}")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    void revoke(@PathVariable UUID id) {
        if (!grants.revoke(id)) {
            throw new ApiException(HttpStatus.NOT_FOUND, "unknown_grant", "There is no active grant with this id.");
        }
    }

    @GetMapping("/audit/teams/{team}")
    List<PastQuery> queriesOf(@PathVariable String team, @RequestParam(required = false) LocalDate day,
                              @RequestParam(defaultValue = "100") @Min(1) @Max(1000) int limit) {
        return audit.queriesOf(team, day == null ? LocalDate.now(clock) : day, limit);
    }

    @GetMapping("/audit/columns/{column}")
    List<ColumnRead> readsOf(@PathVariable String column, @RequestParam(required = false) LocalDate day,
                             @RequestParam(defaultValue = "100") @Min(1) @Max(1000) int limit) {
        return audit.readsOf(column, day == null ? LocalDate.now(clock) : day, limit);
    }

    private static TableSummary summary(TableInfo table) {
        return new TableSummary(table.qualifiedName(), table.rows(), Math.round(table.rows() * table.bytesPerRow()),
                table.partitions().size(), table.partitioning() == null ? null : table.partitioning().column(),
                table.clustering(),
                table.columns().stream().filter(column -> column.policyTag() != null).map(column -> column.name()).toList());
    }
}
