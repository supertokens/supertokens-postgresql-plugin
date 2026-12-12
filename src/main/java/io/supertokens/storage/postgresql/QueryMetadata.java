/*
 *    Copyright (c) 2026, VRAI Labs and/or its affiliates. All rights reserved.
 *
 *    This software is licensed under the Apache License, Version 2.0 (the
 *    "License") as published by the Apache Software Foundation.
 *
 *    You may not use this file except in compliance with the License. You may
 *    obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0
 *
 *    Unless required by applicable law or agreed to in writing, software
 *    distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 *    WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 *    License for the specific language governing permissions and limitations
 *    under the License.
 */

package io.supertokens.storage.postgresql;

import java.util.Locale;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The span/metric dimensions of one SQL statement, resolved ONCE per distinct SQL string per JVM lifetime
 * (see {@link #CACHE}) and reused verbatim on every subsequent execution, so the per-query hot path pays
 * nothing more than one hash lookup.
 *
 * <ul>
 * <li>{@code operationName} — the leading SQL keyword ("SELECT", "INSERT", ...), or the first top-level DML
 * keyword for a CTE query ("WITH ... SELECT"), prefixed with {@code "BATCH "} for batch executions.</li>
 * <li>{@code collectionName} — the primary table the statement targets, lower-cased and stripped of its
 * schema qualifier and quoting, or null when none could be determined.</li>
 * <li>{@code querySummary} — a stable, human-readable summary: the callsite that issued the query when it
 * could be captured ({@code "SimpleClassName.methodName"}, e.g. {@code "SessionQueries.getRefreshTokens"}),
 * falling back to {@code "<operation> <collection>"} or just the operation.</li>
 * <li>{@code spanName} — the DB span's name: {@code "<operation> <collection>"} when a collection is known,
 * else the {@code querySummary}.</li>
 * </ul>
 *
 * <p>The cache is deliberately conservative in what it stores (a bounded map of immutable records) and in
 * how it fills: under a pathological statement-shape explosion ({@value #MAX_CACHE_SIZE} distinct SQL
 * strings) it simply stops caching — resolution keeps working at the cost of the cold path, which is
 * regex work on a string that a DB round trip dwarfs.
 */
record QueryMetadata(String operationName, String collectionName, String querySummary, String spanName) {

    static final int MAX_CACHE_SIZE = 2048;

    /** Keyed by the exact SQL text (with a {@code "B:"} prefix for batch executions of the same statement). */
    static final ConcurrentHashMap<String, QueryMetadata> CACHE = new ConcurrentHashMap<>();

    private static final Pattern INSERT_INTO =
            Pattern.compile("\\bINSERT\\s+INTO\\s+([a-zA-Z0-9_.\"]+)", Pattern.CASE_INSENSITIVE);
    private static final Pattern UPDATE_TABLE =
            Pattern.compile("\\bUPDATE\\s+([a-zA-Z0-9_.\"]+)", Pattern.CASE_INSENSITIVE);
    private static final Pattern DELETE_FROM =
            Pattern.compile("\\bDELETE\\s+FROM\\s+([a-zA-Z0-9_.\"]+)", Pattern.CASE_INSENSITIVE);
    private static final Pattern FROM_TABLE =
            Pattern.compile("\\bFROM\\s+([a-zA-Z0-9_.\"]+)", Pattern.CASE_INSENSITIVE);

    private static final Set<String> DML_KEYWORDS = Set.of("INSERT", "UPDATE", "DELETE", "SELECT");

    private static final StackWalker STACK_WALKER = StackWalker.getInstance();

    static QueryMetadata resolve(String sql, boolean isBatch) {
        if (sql == null) {
            // defensive: never reached through the query template, whose callers pass SQL constants
            sql = "";
        }
        String key = (isBatch ? "B:" : "") + sql;
        QueryMetadata hit = CACHE.get(key);
        if (hit != null) {
            return hit;
        }

        // Cold path: runs once per distinct SQL string per JVM lifetime.
        String operation = resolveOperationName(sql);
        String collectionName = resolveCollectionName(sql, operation);
        if (isBatch) {
            operation = "BATCH " + operation;
        }
        String callerMethod = resolveCallerMethod();
        String querySummary = callerMethod != null ? callerMethod
                : (collectionName != null ? operation + " " + collectionName : operation);
        String spanName = collectionName != null ? operation + " " + collectionName : querySummary;

        QueryMetadata meta = new QueryMetadata(operation, collectionName, querySummary, spanName);
        if (CACHE.size() < MAX_CACHE_SIZE) {
            CACHE.putIfAbsent(key, meta);
        }
        return meta;
    }

    /**
     * The leading SQL keyword (whitespace and SQL comments skipped), upper-cased. For a CTE query the CTE
     * bodies live inside parentheses, so the operation is the first DML keyword found outside them; a
     * {@code WITH} whose DML cannot be found keeps {@code "WITH"}.
     */
    private static String resolveOperationName(String sql) {
        String first = firstKeyword(sql);
        if (first == null) {
            return "STATEMENT";
        }
        if (!"WITH".equals(first)) {
            return first;
        }
        return topLevelDmlKeyword(sql);
    }

    /**
     * Scans {@code sql} at paren depth 0 (string literals and quoted identifiers excluded) and returns the
     * first DML keyword, or {@code "WITH"} when none is found.
     */
    private static String topLevelDmlKeyword(String sql) {
        int n = sql.length();
        int depth = 0;
        boolean inSingleQuote = false;
        boolean inDoubleQuote = false;
        int wordStart = -1;
        for (int i = 0; i <= n; i++) {
            char c = i < n ? sql.charAt(i) : ' ';
            if (inSingleQuote) {
                if (c == '\'') {
                    inSingleQuote = false;
                }
                continue;
            }
            if (inDoubleQuote) {
                if (c == '"') {
                    inDoubleQuote = false;
                }
                continue;
            }
            if (c == '\'') {
                inSingleQuote = true;
                wordStart = -1;
                continue;
            }
            if (c == '"') {
                inDoubleQuote = true;
                wordStart = -1;
                continue;
            }
            if (c == '(') {
                depth++;
                wordStart = -1;
                continue;
            }
            if (c == ')') {
                depth = Math.max(0, depth - 1);
                wordStart = -1;
                continue;
            }
            if (Character.isLetterOrDigit(c) || c == '_') {
                if (wordStart < 0) {
                    wordStart = i;
                }
            } else {
                if (wordStart >= 0 && depth == 0) {
                    String word = sql.substring(wordStart, i).toUpperCase(Locale.ROOT);
                    if (DML_KEYWORDS.contains(word)) {
                        return word;
                    }
                }
                wordStart = -1;
            }
        }
        return "WITH";
    }

    /**
     * The first word of {@code sql}, skipping leading whitespace and SQL comments (double-dash to end of
     * line, and slash-star blocks), upper-cased; null when the statement has no first word.
     */
    private static String firstKeyword(String sql) {
        int n = sql.length();
        int i = 0;
        while (i < n) {
            char c = sql.charAt(i);
            if (Character.isWhitespace(c)) {
                i++;
                continue;
            }
            if (c == '-' && i + 1 < n && sql.charAt(i + 1) == '-') {
                while (i < n && sql.charAt(i) != '\n') {
                    i++;
                }
                continue;
            }
            if (c == '/' && i + 1 < n && sql.charAt(i + 1) == '*') {
                int end = sql.indexOf("*/", i + 2);
                i = end < 0 ? n : end + 2;
                continue;
            }
            break;
        }
        int start = i;
        while (i < n && !Character.isWhitespace(sql.charAt(i))) {
            i++;
        }
        return start == i ? null : sql.substring(start, i).toUpperCase(Locale.ROOT);
    }

    /**
     * The primary table of the statement, lower-cased, unquoted and stripped of its schema qualifier
     * ({@code schema.table} -> {@code table}); null when no table could be determined. For reads the first
     * {@code FROM <table>} match wins, which finds the real inner table of {@code SELECT COUNT(*) FROM
     * (SELECT ... FROM app_id_to_user_id ...)} because {@code FROM (} does not match the identifier pattern.
     */
    private static String resolveCollectionName(String sql, String operation) {
        Pattern pattern;
        switch (operation) {
            case "INSERT":
                pattern = INSERT_INTO;
                break;
            case "UPDATE":
                pattern = UPDATE_TABLE;
                break;
            case "DELETE":
                pattern = DELETE_FROM;
                break;
            default:
                pattern = FROM_TABLE;
                break;
        }
        Matcher matcher = pattern.matcher(sql);
        if (!matcher.find()) {
            return null;
        }
        String name = matcher.group(1);
        int dot = name.lastIndexOf('.');
        if (dot >= 0) {
            name = name.substring(dot + 1);
        }
        name = name.replace("\"", "");
        if (name.isEmpty()) {
            return null;
        }
        return name.toLowerCase(Locale.ROOT);
    }

    /**
     * The first callsite on the stack inside this plugin's own code — where the query was issued from — as
     * {@code "SimpleClassName.methodName"} (e.g. {@code "SessionQueries.getRefreshTokens"}), or null when
     * the stack holds none. The template/context/metadata frames themselves are skipped; {@code Start} is
     * only used as a last-resort fallback (queries reach the template through query classes, not through
     * {@code Start} directly), and javac's synthetic {@code lambda$<enclosingMethod>$<n>} names are folded
     * back to their enclosing method.
     */
    private static String resolveCallerMethod() {
        // result[0] = the accepted caller, result[1] = the Start fallback; no short-circuiting, but this
        // runs once per distinct SQL string and a query stack is a few dozen frames
        return STACK_WALKER.walk(stream -> {
            String[] result = new String[2];
            stream.forEach(frame -> {
                if (result[0] != null) {
                    return;
                }
                String className = frame.getClassName();
                if (!className.startsWith("io.supertokens.storage.postgresql.")) {
                    return;
                }
                String simpleName = className.substring(className.lastIndexOf('.') + 1);
                String methodName = frame.getMethodName();
                boolean isStart = simpleName.equals("Start") || simpleName.startsWith("Start$");
                if (isStart) {
                    if (result[1] == null) {
                        result[1] = "Start." + methodName;
                    }
                    return;
                }
                if (simpleName.equals("QueryExecutorTemplate") || simpleName.equals("QueryMetadata")
                        || simpleName.equals("DbTelemetryContext")) {
                    return;
                }
                if (methodName.startsWith("ajc$")) {
                    return;
                }
                if (methodName.startsWith("lambda$")) {
                    // javac names lambdas "lambda$<enclosingMethod>$<n>"; ajc/ECJ names them "lambda$<n>".
                    // Extract the enclosing method name when present, otherwise skip the synthetic frame so
                    // StackWalker picks up the real enclosing method directly below it on the stack.
                    String rest = methodName.substring("lambda$".length());
                    int dollar = rest.lastIndexOf('$');
                    if (dollar > 0) {
                        String enclosing = rest.substring(0, dollar);
                        result[0] = simpleName + "." + enclosing;
                    }
                    return;
                }
                result[0] = simpleName + "." + methodName;
            });
            return result[0] != null ? result[0] : result[1];
        });
    }
}
