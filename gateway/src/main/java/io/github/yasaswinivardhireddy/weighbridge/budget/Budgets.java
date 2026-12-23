package io.github.yasaswinivardhireddy.weighbridge.budget;

import java.sql.Date;
import java.time.LocalDate;
import java.util.Optional;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/**
 * Daily limits on the bytes a team may scan. A query reserves its estimate before it starts and settles the real
 * amount afterwards. The reservation is one conditional UPDATE, so concurrent queries cannot overspend together.
 */
@Repository
public class Budgets {

    public record Budget(String team, long dailyBytes, long perQueryBytes, long reservedBytes, long billedBytes) {

        public long remainingBytes() {
            return Math.max(0, dailyBytes - reservedBytes - billedBytes);
        }
    }

    private final JdbcClient jdbc;

    Budgets(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    public void set(String team, long dailyBytes, long perQueryBytes) {
        jdbc.sql("""
                INSERT INTO team_budgets (team, daily_bytes, per_query_bytes) VALUES (:team, :daily, :perQuery)
                ON CONFLICT (team) DO UPDATE
                SET daily_bytes = excluded.daily_bytes, per_query_bytes = excluded.per_query_bytes""")
                .param("team", team).param("daily", dailyBytes).param("perQuery", perQueryBytes).update();
    }

    public Optional<Budget> find(String team, LocalDate day) {
        return jdbc.sql("""
                SELECT b.team, b.daily_bytes, b.per_query_bytes,
                       coalesce(u.reserved_bytes, 0) AS reserved_bytes, coalesce(u.billed_bytes, 0) AS billed_bytes
                FROM team_budgets b LEFT JOIN daily_usage u ON u.team = b.team AND u.day = :day
                WHERE b.team = :team""")
                .param("team", team).param("day", Date.valueOf(day)).query(Budget.class).optional();
    }

    /** Sets bytes aside. Returns false when they no longer fit in today's budget. */
    public boolean reserve(String team, LocalDate day, long bytes) {
        jdbc.sql("INSERT INTO daily_usage (team, day) VALUES (:team, :day) ON CONFLICT DO NOTHING")
                .param("team", team).param("day", Date.valueOf(day)).update();
        return jdbc.sql("""
                UPDATE daily_usage u SET reserved_bytes = u.reserved_bytes + :bytes
                FROM team_budgets b
                WHERE u.team = :team AND u.day = :day AND b.team = u.team
                  AND u.reserved_bytes + u.billed_bytes + :bytes <= b.daily_bytes""")
                .param("team", team).param("day", Date.valueOf(day)).param("bytes", bytes).update() == 1;
    }

    /** Replaces a reservation with what the query really cost. */
    public void settle(String team, LocalDate day, long reserved, long billed) {
        jdbc.sql("""
                UPDATE daily_usage SET reserved_bytes = reserved_bytes - :reserved, billed_bytes = billed_bytes + :billed
                WHERE team = :team AND day = :day""")
                .param("team", team).param("day", Date.valueOf(day)).param("reserved", reserved)
                .param("billed", billed).update();
    }
}
