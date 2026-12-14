# LLM Stream Sampler for Apache JMeter

A JMeter sampler for load testing streaming LLM chat APIs. It reads Ollama's native NDJSON
stream and the SSE streams of OpenAI-compatible servers, Anthropic and Gemini. For every request it records time to first token
(TTFT), inter-token latency (ITL), generation time and token rates as extra columns of the same
JMeter sample, so it never creates a second sample.

Supported APIs:
- [Ollama](https://ollama.com), a server for running open models locally. Its native
  [chat and generate API](https://github.com/ollama/ollama/blob/main/docs/api.md) streams
  NDJSON: one JSON object per line.
- The [OpenAI Chat Completions API](https://platform.openai.com/docs/api-reference/chat/create)
  and servers that copy it. With `"stream": true` it streams
  [server-sent events (SSE)](https://platform.openai.com/docs/api-reference/chat-streaming).
- The [Anthropic Messages API](https://platform.claude.com/docs/en/api/messages). With
  `"stream": true` it streams [typed SSE events](https://platform.claude.com/docs/en/build-with-claude/streaming).
- The [Gemini API](https://ai.google.dev/api/generate-content#method:-models.streamgeneratecontent).
  `:streamGenerateContent?alt=sse` streams SSE events.

| Endpoint | Stream format |
|---|---|
| Ollama `/api/chat`, `/api/generate` | NDJSON |
| OpenAI and OpenAI-compatible `/v1/chat/completions`, `/v1/completions` (OpenAI, Ollama `/v1`, vLLM, LM Studio, llama.cpp server, …) | SSE |
| Anthropic `https://api.anthropic.com/v1/messages` | SSE |
| Gemini `https://generativelanguage.googleapis.com/v1beta/models/<model>:streamGenerateContent?alt=sse` | SSE |
| NVIDIA API catalog ([build.nvidia.com](https://build.nvidia.com)) `https://integrate.api.nvidia.com/v1/chat/completions`, OpenAI-compatible; reasoning models stream `reasoning_content` | SSE |

With Stream format `auto`, the sampler tells the four apart by itself: NDJSON or SSE from the
response's content type, and for SSE the provider from the events.

The sampler works with any model these servers host. Not supported: OpenAI's Responses API
(`/v1/responses`), Amazon Bedrock's own streaming API, the Gemini Live API, and non-streaming
requests.

## Quick start

Requirements: JMeter 5.5 or newer (tested on 5.6.3) and Java 11 or newer.

1. Download `llm-stream-sampler-1.1.0.jar` from the
   [latest release](https://github.com/svinoth1991/LLMStreamingSampler/releases/latest), which
   also lists its SHA-256 checksum. The same jar is in [`dist/`](dist/llm-stream-sampler-1.1.0.jar).
2. Copy it into `<JMETER_HOME>/lib/ext`.
3. Restart JMeter.
4. Add the sampler with **Add → Sampler → LLM Stream Sampler (Ollama, OpenAI, Anthropic, Gemini)**.

The jar has no dependencies of its own: it uses the HttpClient 4 and Jackson libraries that
ship with JMeter. For distributed tests, copy it to every load generator as well.

## Sampler fields

The sampler set up for Ollama's native chat API:

![LLM Stream Sampler configured for Ollama /api/chat](Images/ollama_chat_request.png)

The same sampler for an OpenAI-compatible endpoint:

![LLM Stream Sampler configured for an OpenAI-compatible /v1/chat/completions endpoint](Images/openAI_chat_request.png)

For Gemini's streaming endpoint (`:streamGenerateContent?alt=sse`, key in `x-goog-api-key`):

![LLM Stream Sampler configured for the Gemini streamGenerateContent endpoint](Images/Gemini.png)

For Anthropic's Messages API (`/v1/messages`, here pointed at a local mock server, key in `x-api-key`):

![LLM Stream Sampler configured for the Anthropic /v1/messages endpoint](Images/Anthropic.png)

| Field | Notes |
|---|---|
| URL | Full endpoint, e.g. `http://localhost:11434/api/chat`. See the table above for each API. |
| Stream format | `auto` uses SSE when the response type is `text/event-stream`, NDJSON otherwise, and detects the SSE provider (OpenAI-compatible, Anthropic or Gemini) from the events. `ndjson` forces Ollama's format; `sse` forces SSE with the provider detected; `anthropic` and `gemini` force that provider's events. |
| Headers | One `Name: value` per line, e.g. `Authorization: Bearer ${API_KEY}`. The values of `Authorization`, `x-api-key`, `x-goog-api-key`, `api-key` and `Proxy-Authorization`, and API keys in the URL such as `?key=`, are shown as `***`; see [API keys in the results](#api-keys-in-the-results). |
| Body (JSON) | Sent as written; JMeter variables and functions work. Keep `"stream": true`. For `/v1` endpoints, add `"stream_options": {"include_usage": true}` to get token counts. |
| Connect / Response timeout (ms) | The response timeout covers the whole stream. |
| Keep response text | Puts the generated text in the response data, which assertions need. Turn it off at high load to save memory. |

Example body for Ollama `/api/chat`:

```json
{
  "model": "llama3.2",
  "messages": [{ "role": "user", "content": "Explain performance testing in 3 lines" }],
  "stream": true,
  "options": { "num_predict": 128 }
}
```

Example body for an OpenAI-compatible `/v1/chat/completions`:

```json
{
  "model": "gpt-4o-mini",
  "messages": [{ "role": "user", "content": "Explain performance testing in 3 lines" }],
  "stream": true,
  "stream_options": { "include_usage": true },
  "max_tokens": 128
}
```

Example for the Anthropic Messages API. Headers:

```
x-api-key: ${__groovy(System.getenv("ANTHROPIC_API_KEY"),)}
anthropic-version: 2026-10-21
```

Body (`max_tokens` is required by Anthropic):

```json
{
  "model": "claude-opus-5-5",
  "max_tokens": 1024,
  "output_config": { "effort": "low" },
  "messages": [{ "role": "user", "content": "Explain performance testing in 3 lines" }],
  "stream": true
}
```

Example for Gemini. The model is part of the URL, not the body, and the URL must end in
`?alt=sse`:

```
https://generativelanguage.googleapis.com/v1beta/models/gemini-flash-latest:streamGenerateContent?alt=sse
```

Header:

```
x-goog-api-key: ${__groovy(System.getenv("GEMINI_API_KEY"),)}
```

Body:

```json
{
  "contents": [{ "role": "user", "parts": [{ "text": "Explain performance testing in 3 lines" }] }],
  "generationConfig": { "maxOutputTokens": 128, "thinkingConfig": { "thinkingBudget": 0 } }
}
```

The `${__groovy(System.getenv(...),)}` form reads the key from an environment variable, so
it is not saved in the `.jmx` file. Set the variable before you start JMeter. You can also
type the key into the header, but then it is stored in plain text in the test plan.

### API keys in the results

The sampler replaces API keys with `***` before it stores a result. It masks the values of
these headers: `Authorization`, `x-api-key`, `x-goog-api-key`, `api-key` and
`Proxy-Authorization`. It also masks these URL query parameters: `key`, `api_key`, `apikey`,
`api-key` and `access_token`.

| Where | What you see |
|---|---|
| View Results Tree, Request tab | The masked header values and URL parameters show as `***`, in the request headers and in the request line |
| JTL file | The `URL` column shows `***` for a key in the URL. Request headers and request data are not saved by default; if you turn them on (`jmeter.save.saveservice.requestHeaders`, `jmeter.save.saveservice.samplerData`), they are masked too |
| HTML report | It contains no URLs or headers, so keys never appear in it |
| Error messages | A `config_error` message that quotes the URL shows `***` for the key |

Not masked:
- A key typed into the test plan. JMeter saves the `.jmx` file as written, so use an
  environment variable as shown above.
- A key inside the request body.
- A header with any other name, such as `X-Custom-Token`.

### Limiting the answer length: `num_predict`, `max_tokens` and `maxOutputTokens`

| Field | API | Where it goes in the body |
|---|---|---|
| `num_predict` | Ollama native (`/api/chat`, `/api/generate`) | Inside `options`: `"options": { "num_predict": 128 }` |
| `max_tokens` | OpenAI-compatible (`/v1/...`) | Top level: `"max_tokens": 128` |
| `max_tokens` | Anthropic `/v1/messages` (required) | Top level: `"max_tokens": 1024` |
| `maxOutputTokens` | Gemini | Inside `generationConfig`: `"generationConfig": { "maxOutputTokens": 128 }` |

**What it does.** It sets the maximum number of tokens the model may generate for one answer.
It's a ceiling, not a target. If the model finishes earlier, the answer is shorter. If the
limit is reached, generation stops mid-answer and the response reports it: `"done_reason":
"length"` (Ollama) or `"finish_reason": "length"` (OpenAI). Either way, the sampler records a
complete, successful sample, and `llm_output_tokens` equals the limit.

**Why it's optional.** The sampler sends the body exactly as written and doesn't need either
field. Without one, the model writes until it decides it's done, or until it reaches the
server's default or the model's own maximum output length. It's still recommended for load
tests:

- Response times stay comparable. Without a limit, one answer may be 20 tokens and the next
  400, so elapsed time and generation time vary with answer length, not server performance.
- No single request can run for minutes, holding a JMeter thread and server capacity.
- For stable throughput numbers, combine a limit with a prompt that produces long answers. Every
  request then generates exactly that many tokens, and `llm_output_tps` and `llm_itl_ms`
  become very steady.

**Setting it to `-1`.**

- **Ollama (`num_predict: -1`)**: no limit. The model generates until it emits its end token
  or fills the context window. This is also Ollama's default, unless the model's Modelfile sets
  a limit, so it usually behaves the same as leaving the field out. Answer lengths and response times then vary from request to request. A model
  that doesn't stop can keep generating until the context is full and may hit the sampler's
  response timeout, which records a `timeout` failure.
- **Ollama `/v1` (`max_tokens: -1`)**: Ollama also accepts it and treats it as no limit. On
  Ollama both `-1` and leaving the field out mean "no limit", so either works there.
- **OpenAI and most other OpenAI-compatible servers (`max_tokens: -1`)**: invalid. The value
  must be 1 or more, and the server answers with HTTP 400, which the sampler records as a
  failed sample. For no limit, leave `max_tokens` out instead. When `max_tokens` is missing,
  OpenAI applies no limit of its own. The model writes until it finishes the answer, or until
  it reaches the model's maximum output length.

- **Anthropic (`max_tokens`)**: the field is required, and it must be 1 or more; without it
  or with `-1` the request fails with HTTP 400. At the limit the stream ends with
  `"stop_reason": "max_tokens"`, which the sampler records as a successful sample.
- **Gemini (`maxOutputTokens`)**: optional. Leave it out to let the model use its own maximum.
  At the limit the stream ends with `"finishReason": "MAX_TOKENS"`, which the sampler records
  as a successful sample.

**Thinking counts toward the limit.** On models that think before they answer, such as current
Anthropic and Gemini models, the thinking tokens use up part of the limit. With a low
limit, the answer can be cut short or empty. Set the limit high enough (the Anthropic example
uses 1024 with low effort), or turn thinking off where the model allows it, as the Gemini
example does with `"thinkingBudget": 0`.

Newer OpenAI models use `max_completion_tokens` instead of `max_tokens`, and OpenAI's
reasoning models reject `max_tokens`. Use the field your model's API documentation names.

## Columns written to the JTL

| Column | Meaning | Formula |
|---|---|---|
| `Latency` (built in) | Time to first token, in whole ms | |
| `elapsed` (built in) | Whole request, including the full stream | |
| `llm_ttft_ms` | Time to first token | first token − request start |
| `llm_itl_ms` | Mean inter-token latency | generation time ÷ (output tokens − 1) |
| `llm_generation_time_ms` | Decode phase, without TTFT | end of stream − first token |
| `llm_input_tokens` | Prompt tokens | Ollama `prompt_eval_count`; OpenAI `usage.prompt_tokens`; Anthropic `input_tokens` + `cache_read_input_tokens` + `cache_creation_input_tokens`; Gemini `promptTokenCount` |
| `llm_output_tokens` | Generated tokens | Ollama `eval_count`; OpenAI `usage.completion_tokens`; Anthropic `output_tokens`; Gemini `candidatesTokenCount` + `thoughtsTokenCount`. If the server sends no count, the number of streamed chunks |
| `llm_input_tps` | Prefill speed | input tokens ÷ TTFT |
| `llm_output_tps` | Decode speed | (output tokens − 1) ÷ generation time |
| `llm_total_tps` | End-to-end token throughput | (input + output tokens) ÷ elapsed |
| `llm_e2e_ms` | End-to-end response time of a successful call | end of stream − request start |

- All times are measured on the client, with 2 decimals.
- A cell is blank when its value can't be known. Examples: the request failed; there was only
  one output token, so there is no ITL; or the server sent no input token count.
- Reasoning ("thinking") and tool-call chunks count as tokens for TTFT, because they are
  generated output. They are not added to the response text.
- Gemini and Anthropic count thinking tokens as output tokens, so `llm_output_tokens`
  includes them, as Ollama's `eval_count` does.

**How the columns get into the JTL.** When a test plan that contains the sampler is loaded,
the sampler adds its variable names to the `sample_variables` property, so every result file
gets the columns.
- To manage `sample_variables` yourself, set `llmstream.auto_sample_variables=false`.
  - **What the default does.** JMeter writes a variable to the JTL only if its name is in
    `sample_variables`. The plugin adds its column names to that list and keeps any names
    already there. For example, `sample_variables=SESSION_ID` becomes
    `sample_variables=SESSION_ID,llm_ttft_ms,…,llm_e2e_ms`.
  - **What `false` does.** The plugin leaves `sample_variables` alone, and JMeter writes only
    the columns you list. Use it to keep fewer columns, for example
    `sample_variables=llm_ttft_ms,llm_output_tps`; to keep no LLM columns; or when your test
    settings must all be visible in the properties files.
  - **Where to set it.** In `bin/user.properties`, as a line of its own without `#`:
    `llmstream.auto_sample_variables=false`. Or on the command line:
    `-Jllmstream.auto_sample_variables=false`.
  - **Dashboard graphs.** Every column a graph uses must stay in your `sample_variables` list.
    If a graph's column is missing from the JTL, the HTML report fails to build, so remove the
    graphs for any columns you drop.
  - **The `sample_variables` line in `llmstream-dashboard.properties`.** It lists all the
    columns so that they are still written when automatic registration is off. Its comment
    lines start with `#`, so JMeter ignores them, and they only mention the switch. Copying
    the file into `user.properties` does not turn automatic registration off.
- After each of its own samples, the sampler blanks its variables, so later samplers in the
  same thread don't repeat the values.
- Read the values in a post-processor or assertion (`${llm_ttft_ms}`), not in a listener.

## Failure codes (response message)

| Code | Meaning |
|---|---|
| `stream_truncated` | The stream ended before its end marker: `done:true` (Ollama), `finish_reason` or `[DONE]` (OpenAI), `message_stop` (Anthropic), `finishReason` `STOP` or `MAX_TOKENS` (Gemini). Also recorded when an SSE stream comes from a provider the sampler doesn't recognise |
| `provider_error` | The server sent an error inside the stream, such as Anthropic's `overloaded_error`; or it declined to answer: Anthropic `stop_reason` `refusal`, Gemini `finishReason` `SAFETY`, `RECITATION` and similar, or a blocked prompt (`promptFeedback.blockReason`) |
| HTTP status | A non-2xx response; the response data holds the first 4 KB of the error body |
| `timeout` | A connect or response timeout was reached |
| `connect_error` | The connection failed |
| `stream_error` | An I/O error happened while reading the stream |
| `interrupted` | The test was stopped |
| `config_error` | A sampler field is invalid, such as a bad URL or timeout. Also: a Gemini `:streamGenerateContent` URL without `?alt=sse` or a `:generateContent` URL (caught before sending), and a reply that is one JSON array, not a stream |

## Example test plan and HTML report graphs

[`examples/ollama-stream-test.jmx`](examples/ollama-stream-test.jmx) has four transactions:

| Transaction | Calls | Runs |
|---|---|---|
| `01_Ollama chat (NDJSON)` | local Ollama `/api/chat` | always |
| `02_OpenAI-compatible (SSE)` | local Ollama `/v1/chat/completions` | always |
| `03_Gemini (SSE)` | Gemini API | only when the `GEMINI_API_KEY` environment variable is set |
| `04_Anthropic (SSE)` | Anthropic Messages API | only when the `ANTHROPIC_API_KEY` environment variable is set |

The API keys are read from the environment variables, so the test plan holds no keys. Its
other settings come from properties:

```
jmeter -n -t examples/ollama-stream-test.jmx -l result.jtl \
       -q examples/llmstream-dashboard.properties -e -o report \
       -Jhost=localhost -Jport=11434 -Jmodel=qwen2.5:3b -Jthreads=5 -Jrampup=10 -Jduration=300
```

To include the cloud APIs, set the keys first, for example in PowerShell:

```powershell
$env:GEMINI_API_KEY = "..."
$env:ANTHROPIC_API_KEY = "..."
```

Optional properties: `-Jgemini_model=` (default `gemini-flash-latest`), `-Janthropic_model=`
(default `claude-opus-5-5`) and `-Janthropic_url=` (default
`https://api.anthropic.com/v1/messages`).

[`examples/llmstream-dashboard.properties`](examples/llmstream-dashboard.properties) adds nine
LLM graphs to the HTML report, under **Charts → Custom Graphs**: TTFT, ITL, generation time,
input, output and total tokens/s, end-to-end response time, and the input and output tokens
per request (ISL and OSL).

- Each graph draws one line: the average of that column over all LLM samples in each time
  bucket. Blank cells are skipped, not counted as 0.
- Pass the file with `-q` for each run, or append it to `<JMETER_HOME>/bin/user.properties`
  to get the graphs in every report.
- JMeter refuses to build a report if a graph's column is missing from the JTL. With the
  graphs in `user.properties`, `jmeter -g` therefore fails for JTL files recorded without
  these columns, such as results recorded before you installed the plugin.

## Screenshots

HTML report from a run against a local Ollama (`qwen2.5:3b`, 1 user) with both example
samplers. The LLM graphs are on the report's **Custom Graphs** page.

The last point in each graph is a single `/api/chat` request that stalled partway through its
answer. Its TTFT was normal (230 ms), but its 21 tokens took 241 s, so ITL rose to about 12 s
and output tokens/s fell to almost 0. The request still completed successfully.

![Custom Graphs page](Images/Screenshot%202026-12-10%20231315.png)
![End-to-end response time and generation time](Images/Screenshot%202026-12-10%20231438.png)
![Input tokens per second and inter-token latency](Images/Screenshot%202026-12-10%20231520.png)
![Output and total tokens per second](Images/Screenshot%202026-12-10%20231550.png)
![Time to first token](Images/Screenshot%202026-12-10%20231609.png)

## Build from source

Needs JDK 11 or newer and a JMeter installation (the build compiles against its jars).

Windows (PowerShell):

```powershell
.\build.ps1 -JMeterHome C:\path\to\apache-jmeter-5.6.3 -Install
```

Linux / macOS:

```sh
./build.sh /path/to/apache-jmeter-5.6.3 --install
```

Both scripts write `target/llm-stream-sampler-1.1.0.jar`; with the install option they also
copy it into `lib/ext`. If `JMETER_HOME` is set, you can leave out the JMeter path. A
`pom.xml` is included for Maven users.

## Things to know

- The first request in each JMeter JVM includes class loading, which adds roughly 0.5–1 s to
  its TTFT. Ollama's first request also includes loading the model. Use a warm-up period, or
  leave the first minute out of the analysis.
- These are client-side timings, so they include network and HTTP overhead. Ollama's own
  `eval_count / eval_duration` will be slightly higher than `llm_output_tps`.
- Each JMeter thread holds one open stream at a time. To simulate N concurrent users you need
  N threads.
- A Transaction Controller around the sampler gets the same LLM values in its own row.
- Gemini, and Anthropic to a smaller degree, send several tokens per event. TTFT is the time
  to the first event with text; ITL and output tokens/s use the server's token counts, so
  they stay accurate.
- If a model thinks without streaming its thoughts, the thinking time is part of TTFT. Users
  wait for it too, so this is the right number, but it makes TTFT much longer than on models
  that don't think.
- Thinking text that is streamed (Ollama and OpenAI-compatible `reasoning` fields,
  Anthropic `thinking` blocks, Gemini parts marked `"thought": true`) counts toward TTFT and
  the token counts but is not added to the response text.
- Google Vertex AI serves Gemini with the same stream format, and Anthropic models
  through `:streamRawPredict` with Anthropic's format. Both work with an `Authorization: Bearer`
  OAuth token, which expires after about an hour; refreshing it, for example in a JSR223
  PreProcessor, is up to the test plan.
- Cloud APIs are rate limited and can be overloaded. HTTP 429, 503 (Gemini) and 529
  (Anthropic) are recorded as failed samples with that status code.

## License

[Apache License 2.0](LICENSE)
