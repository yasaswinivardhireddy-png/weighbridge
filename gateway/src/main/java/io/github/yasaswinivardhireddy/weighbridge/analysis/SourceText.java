package io.github.yasaswinivardhireddy.weighbridge.analysis;

/** Converts the parser's 1-based line and column numbers to offsets in the text. */
final class SourceText {

    private SourceText() {
    }

    static int offset(String text, int line, int column) {
        int start = 0;
        for (int i = 1; i < line; i++) {
            start = text.indexOf('\n', start) + 1;
        }
        return Math.min(start + column - 1, text.length());
    }
}
