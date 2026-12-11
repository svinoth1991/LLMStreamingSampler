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
 *   <li>{@link Dialect#OLLAMA}: Ollama native /api/chat and /api/generate (NDJSON, one JSON object per line).</li>
 *   <li>{@link Dialect#OPENAI}: OpenAI-compatible /v1/chat/completions and /v1/completions over SSE
 *       (Ollama /v1, vLLM, LM Studio, llama.cpp server, OpenAI ...).</li>
 *   <li>{@link Dialect#ANTHROPIC}: Anthropic Messages API /v1/messages over SSE.</li>
 *   <li>{@link Dialect#GEMINI}: Gemini :streamGenerateContent?alt=sse.</li>
 * </ul>
 *
 * Only the fields that matter are read with Jackson's streaming parser; everything else,
 * such as Ollama's large "context" array, is skipped without being materialised.
 */
final class StreamDecoder {

    /** The JSON shape of the streamed events. All but OLLAMA are carried over SSE. */
    enum Dialect { OLLAMA, OPENAI, ANTHROPIC, GEMINI }

    private static final JsonFactory JSON = new JsonFactory();
    private static final int MAX_ERROR_CHARS = 4096;

    private Dialect dialect;                    // null: SSE, provider not yet detected
    private final boolean sse;
    private final StringBuilder text;          // null when the response text is not kept
    private final StringBuilder sseData = new StringBuilder();
    private boolean sseHasData;
    private boolean sseErrorEvent;
    private String raw;                         // the JSON document being parsed

    // Token counts that providers report in parts, -1 when unknown.
    private long promptPart = -1;               // Anthropic input_tokens, Gemini promptTokenCount
    private long cacheReadPart = -1;            // Anthropic cache_read_input_tokens
    private long cacheWritePart = -1;           // Anthropic cache_creation_input_tokens
    private long answerPart = -1;               // Gemini candidatesTokenCount
    private long thoughtsPart = -1;             // Gemini thoughtsTokenCount

    // The Gemini part being read: its "thought" flag may come after its "text".
    private final StringBuilder partText = new StringBuilder();
    private boolean partThought;

    long firstTokenNanos = -1;
    long lastTokenNanos = -1;
    int tokenEvents;
    long inputTokens = -1;                      // server-reported, -1 when unknown
    long outputTokens = -1;                     // server-reported, -1 when unknown
    boolean complete;
    boolean jsonArray;                          // the body is one JSON array, not a stream of events
    String error;

    /**
     * @param dialect the event format, or null for SSE whose provider is detected from the
     *                first event that identifies it (see {@link #detect(String)})
     */
    StreamDecoder(Dialect dialect, boolean keepText) {
        this.dialect = dialect;
        this.sse = dialect != Dialect.OLLAMA;
        this.text = keepText ? new StringBuilder(1024) : null;
    }

    /** Feeds one line of the body. Returns true when this line carried the first token. */
    boolean feed(String line) throws IOException {
        if (error != null) {
            return false;
        }
        if (!sse) {
            if (isBlank(line)) {
                return false;
            }
            if (tokenEvents == 0 && !complete && line.trim().startsWith("[")) {
                jsonArray = true;                           // e.g. Gemini without ?alt=sse
                return false;
            }
            return json(line);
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

    /** The event format in use; null while an SSE stream has not shown which provider it is. */
    Dialect dialect() {
        return dialect;
    }

    /**
     * Reads the top-level fields of one event to tell the SSE providers apart:
     * choices → OpenAI, candidates / usageMetadata / promptFeedback → Gemini,
     * "type": "message_start", "content_block_delta", ... → Anthropic.
     * An event with a top-level error fails the stream whatever the provider.
     */
    private void detect(String doc) throws IOException {
        try (JsonParser p = JSON.createParser(doc)) {
            if (p.nextToken() != JsonToken.START_OBJECT) {
                return;
            }
            while (p.nextToken() == JsonToken.FIELD_NAME) {
                String name = p.currentName();
                JsonToken t = p.nextToken();
                switch (name) {
                    case "choices":
                        dialect = Dialect.OPENAI;
                        return;
                    case "candidates":
                    case "usageMetadata":
                    case "promptFeedback":
                        dialect = Dialect.GEMINI;
                        return;
                    case "type":
                        if (t == JsonToken.VALUE_STRING && isAnthropicEvent(p.getText())) {
                            dialect = Dialect.ANTHROPIC;
                            return;
                        }
                        break;
                    case "error":
                        if (t != JsonToken.VALUE_NULL) {
                            error = cap(doc);
                            return;
                        }
                        break;
                    default:
                        break;
                }
                skip(p, t);
            }
        } catch (com.fasterxml.jackson.core.JsonProcessingException e) {
            // Not valid JSON: ignore the event.
        }
    }

    private static boolean isAnthropicEvent(String type) {
        switch (type) {
            case "message_start":
            case "message_delta":
            case "message_stop":
            case "content_block_start":
            case "content_block_delta":
            case "content_block_stop":
            case "ping":
                return true;
            default:
                return false;
        }
    }

    private boolean json(String doc) throws IOException {
        if (dialect == null) {
            detect(doc);
            if (dialect == null) {
                return false;                       // nothing in this event says which provider
            }
        }
        raw = doc;
        boolean first = false;
        try (JsonParser p = JSON.createParser(doc)) {
            if (p.nextToken() != JsonToken.START_OBJECT) {
                return false;
            }
            JsonToken t;
            while ((t = p.nextToken()) != null) {
                if (t == JsonToken.END_OBJECT) {
                    if (dialect == Dialect.GEMINI && inArrayOf(p.getParsingContext(), "parts")) {
                        first |= endOfPart();                       // a Gemini part just closed
                    }
                    continue;
                }
                if (t == JsonToken.FIELD_NAME || t == JsonToken.END_ARRAY) {
                    continue;
                }
                JsonStreamContext ctx = p.getParsingContext();
                JsonStreamContext container = t.isStructStart() ? ctx.getParent() : ctx;
                String name = p.currentName();
                if (name == null || container == null) {
                    // Array elements have no field name: descend only into the arrays that
                    // hold the answer (choices[], candidates[], parts[]), skip the rest.
                    if (t.isStructStart() && !descendInto(container)) {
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
                switch (dialect) {
                    case OLLAMA:
                        first |= ollama(p, t, name, owner, root);
                        break;
                    case OPENAI:
                        first |= openAi(p, t, name, owner, root);
                        break;
                    case ANTHROPIC:
                        first |= anthropic(p, t, name, owner, root);
                        break;
                    default:
                        first |= gemini(p, t, name, owner, root);
                        break;
                }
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

    /**
     * Anthropic Messages API: typed events, e.g.
     * {"type":"message_start","message":{"usage":{"input_tokens":25}}},
     * {"type":"content_block_delta","delta":{"type":"text_delta","text":".."}},
     * {"type":"message_delta","usage":{"output_tokens":15}}, {"type":"message_stop"}.
     */
    private boolean anthropic(JsonParser p, JsonToken t, String name, String owner, boolean root)
            throws IOException {
        if (root) {
            switch (name) {
                case "type":
                    if (t == JsonToken.VALUE_STRING && "message_stop".equals(p.getText())) {
                        complete = true;
                    }
                    return false;
                case "message":                                     // message_start
                case "delta":                                       // content_block_delta, message_delta
                case "usage":                                       // message_delta
                    return false;                                   // descend
                case "error":
                    return t == JsonToken.VALUE_NULL ? false : fail(p, t);
                default:
                    return skip(p, t);                              // content_block, index, ...
            }
        }
        if ("message".equals(owner)) {
            return "usage".equals(name) ? false : skip(p, t);      // message_start: descend into usage
        }
        if ("delta".equals(owner)) {
            switch (name) {
                case "text":                                        // text_delta
                    return text(p, t, true);
                case "thinking":                                    // thinking_delta
                case "partial_json":                                // input_json_delta (tool use)
                    return text(p, t, false);
                case "stop_reason":                                 // message_delta
                    if (t == JsonToken.VALUE_STRING && "refusal".equals(p.getText())) {
                        error = cap(raw);                           // declined: no real answer
                    }
                    return false;
                default:
                    return skip(p, t);                              // type, signature ...
            }
        }
        if ("usage".equals(owner)) {
            // Counts are cumulative: the latest value of each part wins.
            switch (name) {
                case "input_tokens":
                    promptPart = number(p, t, promptPart);
                    break;
                case "cache_read_input_tokens":
                    cacheReadPart = number(p, t, cacheReadPart);
                    break;
                case "cache_creation_input_tokens":
                    cacheWritePart = number(p, t, cacheWritePart);
                    break;
                case "output_tokens":
                    outputTokens = number(p, t, outputTokens);
                    return false;
                default:
                    return skip(p, t);
            }
            // input_tokens excludes cached tokens; the model still reads them all.
            inputTokens = sum(promptPart, cacheReadPart, cacheWritePart);
            return false;
        }
        return skip(p, t);
    }

    /**
     * Gemini streamGenerateContent?alt=sse: each event is a GenerateContentResponse,
     * {"candidates":[{"content":{"parts":[{"text":".."}]},"finishReason":"STOP"}],
     *  "usageMetadata":{"promptTokenCount":5,"candidatesTokenCount":10}}.
     */
    private boolean gemini(JsonParser p, JsonToken t, String name, String owner, boolean root)
            throws IOException {
        if (root) {
            switch (name) {
                case "candidates":
                case "usageMetadata":
                case "promptFeedback":
                    return false;                                   // descend
                case "error":
                    return t == JsonToken.VALUE_NULL ? false : fail(p, t);
                default:
                    return skip(p, t);                              // modelVersion, responseId ...
            }
        }
        if (owner == null) {
            return skip(p, t);
        }
        switch (owner) {
            case "candidates":
                if ("content".equals(name)) {
                    return false;                                   // descend
                }
                if ("finishReason".equals(name) && t == JsonToken.VALUE_STRING) {
                    String reason = p.getText();
                    if ("STOP".equals(reason) || "MAX_TOKENS".equals(reason)) {
                        complete = true;
                    } else if (!reason.isEmpty() && !"FINISH_REASON_UNSPECIFIED".equals(reason)) {
                        error = cap(raw);                           // SAFETY, RECITATION, ... : no real answer
                    }
                    return false;
                }
                return skip(p, t);
            case "content":
                return "parts".equals(name) ? false : skip(p, t);  // descend into parts[]
            case "parts":
                switch (name) {
                    case "text":
                        if (t == JsonToken.VALUE_STRING) {
                            partText.append(p.getText());
                            return false;                           // counted when the part closes
                        }
                        return skip(p, t);
                    case "thought":
                        partThought = t == JsonToken.VALUE_TRUE;
                        return false;
                    case "functionCall":
                        return present(p, t);
                    default:
                        return skip(p, t);                          // thoughtSignature, inlineData ...
                }
            case "usageMetadata":
                // Repeated in every event; the latest value of each part wins.
                switch (name) {
                    case "promptTokenCount":
                        inputTokens = number(p, t, inputTokens);
                        return false;
                    case "candidatesTokenCount":
                        answerPart = number(p, t, answerPart);
                        break;
                    case "thoughtsTokenCount":
                        thoughtsPart = number(p, t, thoughtsPart);
                        break;
                    default:
                        return skip(p, t);
                }
                // Thinking tokens are generated output too, as in Ollama's eval_count.
                outputTokens = sum(answerPart, thoughtsPart);
                return false;
            case "promptFeedback":
                if ("blockReason".equals(name) && t == JsonToken.VALUE_STRING) {
                    error = cap(raw);                               // the prompt itself was blocked
                    return false;
                }
                return skip(p, t);
            default:
                return skip(p, t);
        }
    }

    /** A Gemini part closed: its text is a token, kept unless the part is a thought. */
    private boolean endOfPart() {
        boolean thought = partThought;
        partThought = false;
        if (partText.length() == 0) {
            return false;
        }
        if (!thought && text != null) {
            text.append(partText);
        }
        partText.setLength(0);
        return token();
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

    /** An object such as a Gemini functionCall: one token event, contents skipped. */
    private boolean present(JsonParser p, JsonToken t) throws IOException {
        if (t != JsonToken.START_OBJECT) {
            return skip(p, t);
        }
        p.skipChildren();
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

    /** Sum of the known parts, -1 when none is known. */
    private static long sum(long... parts) {
        long total = -1;
        for (long v : parts) {
            if (v >= 0) {
                total = (total < 0 ? 0 : total) + v;
            }
        }
        return total;
    }

    /** Whether an array element should be read: only elements of the arrays holding the answer. */
    private boolean descendInto(JsonStreamContext container) {
        switch (dialect) {
            case OPENAI:
                return inArrayOf(container, "choices");
            case GEMINI:
                return inArrayOf(container, "candidates") || inArrayOf(container, "parts");
            default:
                return false;
        }
    }

    private static boolean inArrayOf(JsonStreamContext ctx, String arrayName) {
        return ctx != null && ctx.inArray() && ctx.getParent() != null
                && arrayName.equals(ctx.getParent().getCurrentName());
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
