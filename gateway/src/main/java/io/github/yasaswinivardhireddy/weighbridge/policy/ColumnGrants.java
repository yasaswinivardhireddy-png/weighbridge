package io.github.yasaswinivardhireddy.weighbridge.policy;

import java.time.Clock;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/** Time-limited permission for a team to read columns with a policy tag. Access ends by itself, without a clean-up. */
@Repository
public class ColumnGrants {

    public record Grant(UUID id, String team, String policyTag, String reason, String grantedBy, Instant createdAt,
                        Instant expiresAt) {
    }

    private final JdbcClient jdbc;
    private final Clock clock;

    ColumnGrants(JdbcClient jdbc, Clock clock) {
        this.jdbc = jdbc;
        this.clock = clock;
    }

    public Grant create(String team, String policyTag, String reason, String grantedBy, Instant expiresAt) {
        Grant grant = new Grant(UUID.randomUUID(), team, policyTag, reason, grantedBy, clock.instant(), expiresAt);
        jdbc.sql("""
                INSERT INTO column_grants (id, team, policy_tag, reason, granted_by, created_at, expires_at)
                VALUES (:id, :team, :tag, :reason, :by, :created, :expires)""")
                .param("id", grant.id()).param("team", team).param("tag", policyTag).param("reason", reason)
                .param("by", grantedBy).param("created", utc(grant.createdAt())).param("expires", utc(expiresAt)).update();
        return grant;
    }

    public boolean revoke(UUID id) {
        return jdbc.sql("UPDATE column_grants SET revoked_at = :now WHERE id = :id AND revoked_at IS NULL")
                .param("now", utc(clock.instant())).param("id", id).update() == 1;
    }

    public List<Grant> active(String team) {
        return jdbc.sql("""
                SELECT id, team, policy_tag, reason, granted_by, created_at, expires_at FROM column_grants
                WHERE team = :team AND revoked_at IS NULL AND expires_at > :now ORDER BY expires_at""")
                .param("team", team).param("now", utc(clock.instant())).query(Grant.class).list();
    }

    public Set<String> tagsReadableBy(String team) {
        return new HashSet<>(active(team).stream().map(Grant::policyTag).toList());
    }

    private static OffsetDateTime utc(Instant instant) {
        return instant.atOffset(ZoneOffset.UTC);
    }
}
