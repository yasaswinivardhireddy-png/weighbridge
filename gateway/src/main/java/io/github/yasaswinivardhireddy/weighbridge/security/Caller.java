package io.github.yasaswinivardhireddy.weighbridge.security;

import java.util.List;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.security.oauth2.jwt.Jwt;

/** Who is calling, taken from the verified token. */
public record Caller(String user, String team, List<String> roles) {

    public static Caller of(@AuthenticationPrincipal Jwt token) {
        List<String> roles = token.getClaimAsStringList("roles");
        return new Caller(token.getSubject(), token.getClaimAsString("team"), roles == null ? List.of() : roles);
    }

    public boolean has(String role) {
        return roles.contains(role);
    }
}
