package llmstream.jmeter;

import java.io.BufferedReader;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.Reader;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.Locale;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Pattern;

import org.apache.http.Header;
import org.apache.http.HttpEntity;
import org.apache.http.client.config.RequestConfig;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpPost;
import org.apache.http.conn.ConnectTimeoutException;
import org.apache.http.entity.ByteArrayEntity;
import org.apache.http.entity.ContentType;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.client.HttpClients;
import org.apache.jmeter.samplers.AbstractSampler;
import org.apache.jmeter.samplers.Entry;
import org.apache.jmeter.samplers.Interruptible;
import org.apache.jmeter.samplers.SampleEvent;
import org.apache.jmeter.samplers.SampleListener;
import org.apache.jmeter.samplers.SampleResult;
import org.apache.jmeter.testbeans.TestBean;
import org.apache.jmeter.testelement.ThreadListener;
import org.apache.jmeter.threads.JMeterContextService;
import org.apache.jmeter.threads.JMeterVariables;

/**
 * Streams one LLM request and records per-request LLM metrics as JTL columns.
 *
 * <p>Elapsed = whole stream, Latency = time to first token. The metrics are put into
 * JMeter variables that are registered in {@code sample_variables}, so they are written
 * as extra columns of the sample itself: no second sample is emitted.
 */
public class LlmStreamSampler extends AbstractSampler
        implements TestBean, ThreadListener, Interruptible, SampleListener {

    private static final long serialVersionUID = 1L;

    static final String TTFT = "llm_ttft_ms";
    static final String ITL = "llm_itl_ms";
    static final String GENERATION = "llm_generation_time_ms";
    static final String INPUT_TOKENS = "llm_input_tokens";
    static final String OUTPUT_TOKENS = "llm_output_tokens";
    static final String INPUT_TPS = "llm_input_tps";
    static final String OUTPUT_TPS = "llm_output_tps";
    static final String TOTAL_TPS = "llm_total_tps";
    static final String E2E = "llm_e2e_ms";
    static final String[] VARIABLES = {
        TTFT, ITL, GENERATION, INPUT_TOKENS, OUTPUT_TOKENS, INPUT_TPS, OUTPUT_TPS, TOTAL_TPS, E2E
    };

    private static final ScheduledThreadPoolExecutor WATCHDOG;

    static {
        ScheduledThreadPoolExecutor w = new ScheduledThreadPoolExecutor(1, r -> {
            Thread t = new Thread(r, "llmstream-timeout");
            t.setDaemon(true);
            return t;
        });
        w.setRemoveOnCancelPolicy(true);
        WATCHDOG = w;
        SampleVariables.register(VARIABLES);
    }

    // ------------------------------------------------------------ TestBean properties
    private String url = "";
    private String format = "auto";
    private String headers = "";
    private String body = "";
    private String connectTimeout = "10000";
    private String responseTimeout = "300000";
    private boolean saveResponseText = true;

    private transient CloseableHttpClient client;
    private transient volatile HttpPost current;
    private transient volatile boolean interrupted;

    @Override
    public SampleResult sample(Entry entry) {
        interrupted = false;
        SampleResult res = new SampleResult();
        res.setSampleLabel(getName());
        res.setDataType(SampleResult.TEXT);
        res.setContentType("text/plain");
        res.setDataEncoding(StandardCharsets.UTF_8.name());
        blankVariables();

        String json = body == null ? "" : body;
        byte[] payload = json.getBytes(StandardCharsets.UTF_8);
        HttpPost post;
        long totalMs;
        try {
            URI uri = uri(url);
            checkGeminiStreaming(uri);
            totalMs = millis(responseTimeout, 300_000L, "Response timeout");
            int connectMs = (int) Math.min(Integer.MAX_VALUE, millis(connectTimeout, 10_000L, "Connect timeout"));
            int socketMs = (int) Math.min(Integer.MAX_VALUE, totalMs);
            post = new HttpPost(uri);
            post.setConfig(RequestConfig.custom()
                    .setConnectTimeout(connectMs)
                    .setConnectionRequestTimeout(connectMs)
                    .setSocketTimeout(socketMs)
                    .build());
            post.setHeader("Accept", "application/x-ndjson, text/event-stream, application/json");
            applyHeaders(post, headers);
            post.setEntity(new ByteArrayEntity(payload, ContentType.APPLICATION_JSON));
            res.setURL(new URL(maskUrl(uri.toString())));          // no API key in the JTL
        } catch (Exception e) {
            res.sampleStart();
            res.sampleEnd();
            return fail(res, "config_error", String.valueOf(e.getMessage()));
        }
        res.setSamplerData("POST " + maskUrl(post.getURI().toString()) + "\n\n" + json);
        res.setRequestHeaders(requestHeaders(post));
        res.setSentBytes(payload.length);

        AtomicBoolean timedOut = new AtomicBoolean();
        final HttpPost request = post;
        current = request;
        ScheduledFuture<?> guard = WATCHDOG.schedule(() -> {
            timedOut.set(true);
            request.abort();
        }, totalMs, TimeUnit.MILLISECONDS);

        Counting counter = null;
        StreamDecoder dec = null;
        long t0 = 0;
        long tEnd;
        try {
            res.sampleStart();
            t0 = System.nanoTime();
            try (CloseableHttpResponse resp = client().execute(request)) {
                int status = resp.getStatusLine().getStatusCode();
                res.setResponseCode(Integer.toString(status));
                res.setResponseMessage(resp.getStatusLine().getReasonPhrase());
                res.setResponseHeaders(responseHeaders(resp));
                HttpEntity entity = resp.getEntity();
                if (status / 100 != 2) {
                    String err = readLimited(entity);
                    res.sampleEnd();
                    return fail(res, null, err);
                }
                if (entity == null) {
                    res.sampleEnd();
                    return fail(res, "empty_response", "");
                }
                dec = new StreamDecoder(dialect(entity), saveResponseText);
                counter = new Counting(entity.getContent());
                BufferedReader reader = new BufferedReader(
                        new InputStreamReader(counter, StandardCharsets.UTF_8), 8192);
                String line;
                while ((line = reader.readLine()) != null) {
                    if (dec.feed(line)) {
                        res.latencyEnd();
                    }
                    if (dec.error != null || dec.jsonArray) {
                        break;                  // provider error inside the stream, or not a stream
                    }
                }
                if (dec.endOfStream()) {
                    res.latencyEnd();
                }
                tEnd = System.nanoTime();
                res.sampleEnd();
                if (dec.error != null || dec.jsonArray) {
                    request.abort();            // do not wait for the rest of a failed stream
                }
            }
        } catch (IOException | RuntimeException e) {
            if (res.getEndTime() == 0) {
                res.sampleEnd();
            }
            setBytes(res, counter);
            String why;
            if (timedOut.get() || e instanceof ConnectTimeoutException || e instanceof SocketTimeoutException) {
                why = "timeout";
            } else if (interrupted) {
                why = "interrupted";
            } else if (dec == null) {
                why = "connect_error";
            } else {
                why = "stream_error";
            }
            return fail(res, why, e.getClass().getSimpleName() + ": " + e.getMessage());
        } finally {
            guard.cancel(false);
            current = null;
        }

        setBytes(res, counter);
        if (dec.jsonArray) {
            return fail(res, "config_error", NOT_A_STREAM);
        }
        if (dec.error != null) {
            return fail(res, "provider_error", dec.error);
        }
        if (!dec.complete) {
            return fail(res, "stream_truncated", dec.text());
        }

        res.setSuccessful(true);
        res.setResponseData(dec.text(), StandardCharsets.UTF_8.name());
        if (dec.firstTokenNanos >= 0) {
            res.setLatency(Math.round((dec.firstTokenNanos - t0) / 1_000_000d));
        }
        writeMetrics(dec, t0, tEnd);
        return res;
    }

    // ------------------------------------------------------------------- metrics

    /**
     * TTFT       = first token - request start
     * Generation = end of stream - first token      (decode phase, TTFT excluded)
     * ITL        = generation / (output tokens - 1)
     * Input TPS  = input tokens / TTFT              (prefill speed)
     * Output TPS = (output tokens - 1) / generation (decode speed)
     * Total TPS  = (input + output tokens) / elapsed
     * E2E        = end of stream - request start   (successful requests only)
     */
    private static void writeMetrics(StreamDecoder dec, long t0, long tEnd) {
        JMeterVariables vars = JMeterContextService.getContext().getVariables();
        if (vars == null) {
            return;
        }
        long out = dec.outputTokenCount();
        long in = dec.inputTokens;
        double elapsed = (tEnd - t0) / 1e6;
        put(vars, E2E, fmt(elapsed));
        put(vars, OUTPUT_TOKENS, out >= 0 ? Long.toString(out) : "");
        put(vars, INPUT_TOKENS, in >= 0 ? Long.toString(in) : "");
        if (in >= 0 && elapsed > 0) {
            put(vars, TOTAL_TPS, fmt((in + out) * 1000d / elapsed));
        }
        if (dec.firstTokenNanos < 0) {
            return;                                     // no token at all: nothing else to time
        }
        double ttft = (dec.firstTokenNanos - t0) / 1e6;
        double gen = (tEnd - dec.firstTokenNanos) / 1e6;
        put(vars, TTFT, fmt(ttft));
        put(vars, GENERATION, fmt(gen));
        if (in >= 0 && ttft > 0) {
            put(vars, INPUT_TPS, fmt(in * 1000d / ttft));
        }
        if (out > 1 && gen > 0) {
            put(vars, ITL, fmt(gen / (out - 1)));
            put(vars, OUTPUT_TPS, fmt((out - 1) * 1000d / gen));
        }
    }

    private static String fmt(double v) {
        return BigDecimal.valueOf(v).setScale(2, RoundingMode.HALF_UP).toPlainString();
    }

    private static void put(JMeterVariables vars, String name, String value) {
        vars.put(name, value);
    }

    /** Empty strings rather than absent variables, so the JTL shows blank cells, never "null". */
    private static void blankVariables() {
        JMeterVariables vars = JMeterContextService.getContext().getVariables();
        if (vars != null) {
            for (String v : VARIABLES) {
                vars.put(v, "");
            }
        }
    }

    // ------------------------------------------------------------------ SampleListener

    /**
     * Called after this sampler's sample event has been built (and its variables copied
     * into it): blank the metrics so that later samplers in the thread do not repeat them.
     */
    @Override
    public void sampleOccurred(SampleEvent e) {
        blankVariables();
    }

    @Override
    public void sampleStarted(SampleEvent e) {
        // not used
    }

    @Override
    public void sampleStopped(SampleEvent e) {
        // not used
    }

    // ----------------------------------------------------------------------- HTTP

    private CloseableHttpClient client() {
        if (client == null) {
            client = HttpClients.custom()
                    .useSystemProperties()
                    .disableContentCompression()
                    .disableAutomaticRetries()
                    .disableRedirectHandling()
                    .disableCookieManagement()
                    .setMaxConnPerRoute(4)
                    .setMaxConnTotal(4)
                    .build();
        }
        return client;
    }

    /**
     * The event format to decode: forced by the Stream format setting, or for auto taken from
     * the Content-Type. null means SSE with the provider (OpenAI, Anthropic, Gemini) detected
     * from the events themselves.
     */
    private StreamDecoder.Dialect dialect(HttpEntity entity) {
        String f = format == null ? "" : format.trim().toLowerCase(Locale.ROOT);
        switch (f) {
            case "ndjson":
                return StreamDecoder.Dialect.OLLAMA;
            case "sse":
                return null;
            case "anthropic":
                return StreamDecoder.Dialect.ANTHROPIC;
            case "gemini":
                return StreamDecoder.Dialect.GEMINI;
            default:
                Header ct = entity.getContentType();
                boolean sse = ct != null && ct.getValue().toLowerCase(Locale.ROOT).contains("text/event-stream");
                return sse ? null : StreamDecoder.Dialect.OLLAMA;
        }
    }

    private static URI uri(String s) {
        String u = s == null ? "" : s.trim();
        if (u.isEmpty()) {
            throw new IllegalArgumentException("URL is empty");
        }
        URI uri = URI.create(u);
        String scheme = uri.getScheme();
        if (uri.getHost() == null || !("http".equalsIgnoreCase(scheme) || "https".equalsIgnoreCase(scheme))) {
            throw new IllegalArgumentException("URL must be an http(s) URL: " + maskUrl(u));
        }
        return uri;
    }

    static final String ALT_SSE =
            "Gemini streams SSE only with ?alt=sse: add it to the URL, e.g. .../models/<model>:streamGenerateContent?alt=sse";
    static final String NOT_STREAMING =
            "Gemini :generateContent does not stream: use .../models/<model>:streamGenerateContent?alt=sse";
    static final String NOT_A_STREAM =
            "The response is one JSON array, not a stream of NDJSON lines or SSE events."
            + " For Gemini add ?alt=sse to the URL (.../models/<model>:streamGenerateContent?alt=sse).";

    /** Gemini streams SSE only with alt=sse, and :generateContent never streams: say so before sending. */
    static void checkGeminiStreaming(URI uri) {
        String path = uri.getRawPath() == null ? "" : uri.getRawPath();
        if (path.endsWith(":generateContent")) {
            throw new IllegalArgumentException(NOT_STREAMING);
        }
        if (!path.endsWith(":streamGenerateContent")) {
            return;
        }
        String query = uri.getRawQuery() == null ? "" : uri.getRawQuery();
        for (String param : query.split("&")) {
            if (param.equalsIgnoreCase("alt=sse")) {
                return;
            }
        }
        throw new IllegalArgumentException(ALT_SSE);
    }

    private static final Pattern URL_SECRET =
            Pattern.compile("([?&](?:key|api_key|apikey|api-key|access_token)=)[^&#]*", Pattern.CASE_INSENSITIVE);

    /** The URL with API keys in the query, such as Gemini's ?key=..., replaced by ***. */
    static String maskUrl(String url) {
        return URL_SECRET.matcher(url).replaceAll("$1***");
    }

    private static long millis(String s, long dflt, String what) {
        String v = s == null ? "" : s.trim();
        if (v.isEmpty()) {
            return dflt;
        }
        long ms;
        try {
            ms = Long.parseLong(v);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(what + " must be a whole number of milliseconds: " + v);
        }
        if (ms <= 0) {
            throw new IllegalArgumentException(what + " must be greater than 0");
        }
        return ms;
    }

    private static void applyHeaders(HttpPost post, String block) {
        if (block == null) {
            return;
        }
        for (String line : block.split("\\r?\\n")) {
            int colon = line.indexOf(':');
            if (colon <= 0) {
                continue;
            }
            String name = line.substring(0, colon).trim();
            String value = line.substring(colon + 1).trim();
            if (!name.isEmpty()) {
                post.setHeader(name, value);
            }
        }
    }

    private static String requestHeaders(HttpPost post) {
        StringBuilder sb = new StringBuilder();
        if (post.getFirstHeader("Content-Type") == null) {
            sb.append("Content-Type: application/json\n");
        }
        for (Header h : post.getAllHeaders()) {
            String n = h.getName().toLowerCase(Locale.ROOT);
            boolean secret = n.equals("authorization") || n.equals("x-api-key") || n.equals("api-key")
                    || n.equals("x-goog-api-key") || n.equals("proxy-authorization");
            sb.append(h.getName()).append(": ").append(secret ? "***" : h.getValue()).append('\n');
        }
        return sb.toString();
    }

    private static String responseHeaders(CloseableHttpResponse resp) {
        StringBuilder sb = new StringBuilder(resp.getStatusLine().toString()).append('\n');
        for (Header h : resp.getAllHeaders()) {
            sb.append(h.getName()).append(": ").append(h.getValue()).append('\n');
        }
        return sb.toString();
    }

    private static String readLimited(HttpEntity entity) {
        if (entity == null) {
            return "";
        }
        char[] buf = new char[4096];
        int n = 0;
        try (Reader r = new InputStreamReader(entity.getContent(), StandardCharsets.UTF_8)) {
            int k;
            while (n < buf.length && (k = r.read(buf, n, buf.length - n)) > 0) {
                n += k;
            }
        } catch (IOException e) {
            // keep what was read
        }
        return new String(buf, 0, n);
    }

    private static void setBytes(SampleResult res, Counting counter) {
        if (counter != null) {
            res.setBodySize(counter.count);
            res.setBytes(counter.count);
        }
    }

    private SampleResult fail(SampleResult res, String message, String detail) {
        res.setSuccessful(false);
        if (message != null) {
            if (res.getResponseCode().isEmpty()) {
                res.setResponseCode(message);
            }
            res.setResponseMessage(message);
        }
        res.setResponseData(StreamDecoder.cap(detail == null ? "" : detail), StandardCharsets.UTF_8.name());
        blankVariables();
        return res;
    }

    // ----------------------------------------------------------------- lifecycle

    @Override
    public boolean interrupt() {
        HttpPost p = current;
        if (p == null) {
            return false;
        }
        interrupted = true;
        p.abort();
        return true;
    }

    @Override
    public void threadStarted() {
        // client is created lazily on the first sample
    }

    @Override
    public void threadFinished() {
        if (client != null) {
            try {
                client.close();
            } catch (IOException e) {
                // ignore
            }
            client = null;
        }
    }

    /** Counts body bytes as they are read. */
    private static final class Counting extends FilterInputStream {
        long count;

        Counting(InputStream in) {
            super(in);
        }

        @Override
        public int read() throws IOException {
            int b = super.read();
            if (b >= 0) {
                count++;
            }
            return b;
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            int n = super.read(b, off, len);
            if (n > 0) {
                count += n;
            }
            return n;
        }
    }

    // ------------------------------------------------------- getters and setters

    public String getUrl() {
        return url;
    }

    public void setUrl(String url) {
        this.url = url;
    }

    public String getFormat() {
        return format;
    }

    public void setFormat(String format) {
        this.format = format;
    }

    public String getHeaders() {
        return headers;
    }

    public void setHeaders(String headers) {
        this.headers = headers;
    }

    public String getBody() {
        return body;
    }

    public void setBody(String body) {
        this.body = body;
    }

    public String getConnectTimeout() {
        return connectTimeout;
    }

    public void setConnectTimeout(String connectTimeout) {
        this.connectTimeout = connectTimeout;
    }

    public String getResponseTimeout() {
        return responseTimeout;
    }

    public void setResponseTimeout(String responseTimeout) {
        this.responseTimeout = responseTimeout;
    }

    public boolean isSaveResponseText() {
        return saveResponseText;
    }

    public void setSaveResponseText(boolean saveResponseText) {
        this.saveResponseText = saveResponseText;
    }
}
