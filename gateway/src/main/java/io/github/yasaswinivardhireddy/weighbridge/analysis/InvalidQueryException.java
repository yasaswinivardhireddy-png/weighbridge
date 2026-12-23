package io.github.yasaswinivardhireddy.weighbridge.analysis;

/** The query cannot be parsed, or refers to a table or column that does not exist. */
public class InvalidQueryException extends RuntimeException {

    public InvalidQueryException(String message) {
        super(message);
    }
}
