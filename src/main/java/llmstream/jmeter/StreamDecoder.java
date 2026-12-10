package llmstream.jmeter;

import java.io.IOException;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonStreamContext;
import com.fasterxml.jackson.core.JsonToken;

/**
 * Decodes one streamed LLM response, line by line, without building JSON trees.
 *
 * <ul>
 *   <li>NDJSON: Ollama native /api/chat and /api/generate (one JSON object per line).</li>
 *   <li>SSE: OpenAI-compatible /v1/chat/completions and /v1/completions
 *       (Ollama /v1, vLLM, LM Studio, llama.cpp server, OpenAI ...).</li>
 * </ul>
 *
 * Only the fields that matter are read with Jackson's streaming parser; everything else,
 * such as Ollama's large "context" array, is skipped without being materialised.
 */
final class StreamDecoder {

    private static final JsonFactory JSON = new JsonFactory();
    private static final int MAX_ERROR_CHARS = 4096;

    private final boolean sse;
    private final StringBuilder text;          // null when the response text is not kept
    private final StringBuilder sseData = new StringBuilder();
    private boolean sseHasData;
    private boolean sseErrorEvent;
    private String raw;                         // the JSON document being parsed

    long firstTokenNanos = -1;
    long lastTokenNanos = -1;
    int tokenEvents;
    long inputTokens = -1;                      // server-reported, -1 when unknown
    long outputTokens = -1;                     // server-reported, -1 when unknown
    boolean complete;
    String error;

    StreamDecoder(boolean sse, boolean keepText) {
        this.sse = sse;
        this.text = keepText ? new StringBuilder(1024) : null;
    }

    /** Feeds one line of the body. Returns true when this line carried the first token. */
    boolean feed(String line) throws IOException {
        if (error != null) {
            return false;
        }
        if (!sse) {
            return isBlank(line) ? false : json(line);
        }
        if (line.isEmpty()) {
            return dispatchSse();
        }
        char c = line.charAt(0);
        if (c == ':') {
            return false;                                   // SSE comment / keep-alive
        }
        if (line.startsWith("data:")) {
            int from = line.length() > 5 && line.charAt(5) == ' ' ? 6 : 5;
            if (sseHasData) {
                sseData.append('\n');
            }
            sseData.append(line, from, line.length());
            sseHasData = true;
        } else if (line.startsWith("event:")) {
            sseErrorEvent = "error".equals(line.substring(6).trim());
        }
        return false;                                       // id:, retry: and others are ignored
    }

    /** Called at end of body: flushes an SSE event that was not followed by a blank line. */
    boolean endOfStream() throws IOException {
        return sse && sseHasData && error == null && dispatchSse();
    }

    long outputTokenCount() {
        return outputTokens >= 0 ? outputTokens : tokenEvents;
    }

    String text() {
        return text == null ? "" : text.toString();
    }

    // ------------------------------------------------------------------ SSE

    private boolean dispatchSse() throws IOException {
        String data = sseData.toString().trim();
        boolean errorEvent = sseErrorEvent;
        sseData.setLength(0);
        sseHasData = false;
        sseErrorEvent = false;
        if (data.isEmpty()) {
            return false;
        }
        if (errorEvent) {
            error = cap(data);
            return false;
        }
        if ("[DONE]".equals(data)) {
            complete = true;
            return false;
        }
        return json(data);
    }

    // ----------------------------------------------------------------- JSON

    private boolean json(String doc) throws IOException {
        raw = doc;
        boolean first = false;
        try (JsonParser p = JSON.createParser(doc)) {
            if (p.nextToken() != JsonToken.START_OBJECT) {
                return false;
            }
            JsonToken t;
            while ((t = p.nextToken()) != null) {
                if (t == JsonToken.FIELD_NAME || t == JsonToken.END_OBJECT || t == JsonToken.END_ARRAY) {
                    continue;
                }
                JsonStreamContext ctx = p.getParsingContext();
                JsonStreamContext container = t.isStructStart() ? ctx.getParent() : ctx;
                String name = p.currentName();
                if (name == null || container == null) {
                    // Array elements have no field name: descend only into choices[], skip the rest.
                    if (t.isStructStart() && !isChoice(container)) {
                        p.skipChildren();
                    }
                    continue;
                }
                JsonStreamContext up = container.getParent();
                boolean root = up != null && up.inRoot();
                if (up != null && up.inArray()) {
                    up = up.getParent();
                }
                String owner = up == null ? null : up.getCurrentName();
                first |= sse ? openAi(p, t, name, owner, root) : ollama(p, t, name, owner, root);
                if (error != null) {
                    break;
                }
            }
        } catch (com.fasterxml.jackson.core.JsonProcessingException e) {
            // A line that is not valid JSON: ignore it, like a browser ignores a bad SSE event.
        }
        return first;
    }

    /** Ollama native: {"message":{"content":".."},"done":false} or {"response":".."} ... */
    private boolean ollama(JsonParser p, JsonToken t, String name, String owner, boolean root)
            throws IOException {
        if (root) {
            switch (name) {
                case "response":
                    return text(p, t, true);
                case "thinking":
                    return text(p, t, false);
                case "message":
                    return false;                                   // descend
                case "done":
                    if (t == JsonToken.VALUE_TRUE) {
                        complete = true;
                    }
                    return false;
                case "prompt_eval_count":
                    inputTokens = number(p, t, inputTokens);
                    return false;
                case "eval_count":
                    outputTokens = number(p, t, outputTokens);
                    return false;
                case "error":
                    return fail(p, t);
                default:
                    return skip(p, t);
            }
        }
        if ("message".equals(owner)) {
            switch (name) {
                case "content":
                    return text(p, t, true);
                case "thinking":
                    return text(p, t, false);
                case "tool_calls":
                    return nonEmptyArray(p, t);
                default:
                    return skip(p, t);
            }
        }
        return skip(p, t);
    }

    /** OpenAI-compatible: {"choices":[{"delta":{"content":".."}}],"usage":{..}} */
    private boolean openAi(JsonParser p, JsonToken t, String name, String owner, boolean root)
            throws IOException {
        if (root) {
            switch (name) {
                case "choices":
                case "usage":
                    return false;                                   // descend
                case "error":
                    return t == JsonToken.VALUE_NULL ? false : fail(p, t);
                default:
                    return skip(p, t);
            }
        }
        if (owner == null) {
            return skip(p, t);
        }
        switch (owner) {
            case "choices":
                switch (name) {
                    case "delta":
                    case "message":
                        return false;                               // descend
                    case "text":                                    // /v1/completions
                        return text(p, t, true);
                    case "finish_reason":
                        if (t == JsonToken.VALUE_STRING) {
                            complete = true;
                        }
                        return false;
                    default:
                        return skip(p, t);
                }
            case "delta":
            case "message":
                switch (name) {
                    case "content":
                        return text(p, t, true);
                    case "reasoning_content":
                    case "reasoning":
                        return text(p, t, false);
                    case "tool_calls":
                        return nonEmptyArray(p, t);
                    default:
                        return skip(p, t);
                }
            case "usage":
                if ("prompt_tokens".equals(name)) {
                    inputTokens = number(p, t, inputTokens);
                } else if ("completion_tokens".equals(name)) {
                    outputTokens = number(p, t, outputTokens);
                } else {
                    skip(p, t);
                }
                return false;
            default:
                return skip(p, t);
        }
    }

    // -------------------------------------------------------------- helpers

    private boolean text(JsonParser p, JsonToken t, boolean keep) throws IOException {
        if (t != JsonToken.VALUE_STRING) {
            return skip(p, t);
        }
        String s = p.getText();
        if (s.isEmpty()) {
            return false;
        }
        if (keep && text != null) {
            text.append(s);
        }
        return token();
    }

    private boolean nonEmptyArray(JsonParser p, JsonToken t) throws IOException {
        if (t != JsonToken.START_ARRAY) {
            return skip(p, t);
        }
        JsonToken n = p.nextToken();
        if (n == JsonToken.END_ARRAY) {
            return false;
        }
        while (n != null && n != JsonToken.END_ARRAY) {
            if (n.isStructStart()) {
                p.skipChildren();
            }
            n = p.nextToken();
        }
        return token();
    }

    private boolean token() {
        long now = System.nanoTime();
        lastTokenNanos = now;
        tokenEvents++;
        if (firstTokenNanos < 0) {
            firstTokenNanos = now;
            return true;
        }
        return false;
    }

    private boolean fail(JsonParser p, JsonToken t) throws IOException {
        error = cap(raw);
        return skip(p, t);
    }

    private static boolean skip(JsonParser p, JsonToken t) throws IOException {
        if (t.isStructStart()) {
            p.skipChildren();
        }
        return false;
    }

    private static long number(JsonParser p, JsonToken t, long fallback) throws IOException {
        return t == JsonToken.VALUE_NUMBER_INT ? p.getLongValue() : fallback;
    }

    private boolean isChoice(JsonStreamContext container) {
        return sse && container != null && container.inArray() && container.getParent() != null
                && "choices".equals(container.getParent().getCurrentName());
    }

    private static boolean isBlank(String s) {
        for (int i = 0; i < s.length(); i++) {
            if (!Character.isWhitespace(s.charAt(i))) {
                return false;
            }
        }
        return true;
    }

    static String cap(String s) {
        return s.length() <= MAX_ERROR_CHARS ? s : s.substring(0, MAX_ERROR_CHARS) + "...";
    }
}
