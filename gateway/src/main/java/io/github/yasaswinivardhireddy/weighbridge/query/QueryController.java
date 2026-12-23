package io.github.yasaswinivardhireddy.weighbridge.query;

import io.github.yasaswinivardhireddy.weighbridge.query.QueryService.Check;
import io.github.yasaswinivardhireddy.weighbridge.query.QueryService.Run;
import io.github.yasaswinivardhireddy.weighbridge.security.Caller;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/v1/queries")
class QueryController {

    /** {@code rewrite}: run the cheaper version of the query when there is one. On unless switched off. */
    record QueryRequest(@NotBlank @Size(max = 100_000) String sql, Boolean rewrite) {

        boolean mayRewrite() {
            return rewrite == null || rewrite;
        }
    }

    private final QueryService queries;

    QueryController(QueryService queries) {
        this.queries = queries;
    }

    @PostMapping("/check")
    Check check(@AuthenticationPrincipal Jwt token, @Valid @RequestBody QueryRequest request) {
        return queries.check(Caller.of(token), request.sql(), request.mayRewrite());
    }

    @PostMapping
    ResponseEntity<Run> run(@AuthenticationPrincipal Jwt token, @Valid @RequestBody QueryRequest request,
                            @RequestHeader(name = "Idempotency-Key", required = false) @Size(max = 200) String key) {
        return respond(queries.run(Caller.of(token), key, request.sql(), request.mayRewrite()));
    }

    @GetMapping("/{id}")
    ResponseEntity<Run> find(@AuthenticationPrincipal Jwt token, @PathVariable UUID id) {
        return respond(queries.find(Caller.of(token), id));
    }

    private static ResponseEntity<Run> respond(Run run) {
        return ResponseEntity.status(switch (run.status()) {
            case "RUNNING" -> HttpStatus.ACCEPTED;
            case "FAILED" -> HttpStatus.UNPROCESSABLE_ENTITY;
            default -> HttpStatus.OK;
        }).header("Location", "/v1/queries/" + run.id()).body(run);
    }
}
