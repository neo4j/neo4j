# GenAI Plugin — Developer Guide

This module (`org.neo4j.genai`) builds the JAR that provides Neo4j's built-in GenAI procedures and
functions: calling out to LLM/embedding providers (OpenAI, Azure OpenAI, AWS Bedrock, Google Vertex AI, Typesafe)
directly from Cypher.

## `ai.*` vs. legacy `genai.vector.*`

There are two generations of callables in this plugin:

- **`ai.*`** — the current namespace (`ai.text.chat`, `ai.text.completion`, `ai.text.embed`, etc.). This is
  what we actively develop. **Every `ai.*` procedure/function is Cypher 25 only** — see below.
- **`genai.vector.*`** — the legacy namespace (`genai.vector.encode`, `genai.vector.encodeBatch`,
  `genai.vector.listEncodingProviders`). These still work under Cypher 5. Under Cypher 25 they're
  registered too, but marked deprecated in favor of their `ai.*` replacement:

  | Legacy | Replacement |
  |---|---|
  | `genai.vector.encode` | `ai.text.embed` |
  | `genai.vector.encodeBatch` | `ai.text.embedBatch` |
  | `genai.vector.listEncodingProviders` | `ai.text.embed.providers` |

  Legacy code lives under `src/main/java/org/neo4j/genai/vector/` and has its own separate provider
  implementations (`vector/providers/Deprecated*.java`) — these are **not** shared with the current
  provider stack under `ai/`. Treat this namespace as maintenance-only; new work goes into `ai.*`.

## Cypher 25 requirement

Procedures/functions don't have a version field on `@Procedure`/`@UserFunction` themselves. Version
scoping is a separate, kernel-level annotation:

```java
// public/community/kernel/.../org/neo4j/kernel/api/procedure/QueryLanguageScope.java
@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
public @interface QueryLanguageScope {
    QueryLanguage[] scope(); // QueryLanguage.CYPHER_5 / CYPHER_25
}
```

Every current `ai.*` method is annotated `@QueryLanguageScope(scope = {QueryLanguage.CYPHER_25})` with no
`CYPHER_5` sibling — for example:

```java
// ai/text/embed/VectorEmbedding.java
@UserFunction(name = "ai.text.embed")
@Description("Encode a given resource as a vector using the named provider.")
@QueryLanguageScope(scope = {QueryLanguage.CYPHER_25})
public VectorValue encode(...)
```

The legacy namespace shows the pattern for supporting both versions at once — the **same Cypher name**
is backed by two Java methods, each scoped to one `QueryLanguage`, only one of them deprecated:

```java
// vector/DeprecatedVectorEncoding.java
@UserFunction(name = "genai.vector.encode")
@QueryLanguageScope(scope = {QueryLanguage.CYPHER_5})
public Value encodeCypher5(...) { ... }

@Deprecated
@UserFunction(name = "genai.vector.encode", deprecatedBy = "ai.text.embed")
@QueryLanguageScope(scope = {QueryLanguage.CYPHER_25})
public Value encode(...) { ... }
```

**If you add a new procedure/function, it should be Cypher 25 only** unless you have a specific reason to
support Cypher 5 (in which case follow the dual-overload pattern above).

## Procedures & functions reference

All current (`ai.*`) callables, grouped by feature. Configuration is always a `MAP` whose required/optional
keys depend on `provider` — call the matching `.providers()` procedure to introspect them at runtime.

### Text chat
- `ai.text.chat(prompt, chatId, provider, configuration = {})` :: `MAP {message, chatId}` — one turn of a
  stateful chat; pass the returned `chatId` back in to continue the conversation.
- `ai.text.chat.providers()` — lists registered chat providers.

Providers: **Azure OpenAI**, **OpenAI**. (Bedrock and Vertex AI do not have a chat provider — use
completion instead.)

### Text completion
- `ai.text.completion(prompt, provider, configuration = {})` :: `STRING` — one-shot text generation.
- `ai.text.completion.providers()`
- `ai.text.aggregateCompletion(value, prompt, provider, configuration = {})` :: `STRING` — an aggregation
  function; concatenates `value` across rows under one leading `prompt`, then completes once.

Providers: **Azure OpenAI**, **Bedrock** (Converse), **Bedrock-Nova**, **Bedrock-Titan** (deprecated within
this stack — superseded by Converse/Nova, kept for compatibility), **OpenAI**, **VertexAI**.

### Text structured completion
- `ai.text.structuredCompletion(prompt, schema, provider, configuration = {})` :: `MAP` — completion
  constrained to a JSON `schema`.
- `ai.text.structuredCompletion.providers()`
- `ai.text.aggregateStructuredCompletion(value, prompt, schema, provider, configuration = {})` :: `MAP` —
  aggregating variant.

Providers: **Azure OpenAI**, **Bedrock** (Converse only — implemented via Bedrock's tool-use mechanism, no
native structured-output API), **OpenAI**, **VertexAI**. No Nova/Titan.

### Text decisions
`ai.text.decide` answers a set of questions about some text and returns probabilities rather than free
text. It is the general form; `classify`, `score` and `predicate` are specialisations of one question type
each, and are implemented on top of it (they call the same `TextDecide.Providers`, so every decide provider
supports them with no extra provider code).

- `ai.text.decide(input, questions, provider, configuration = {})` :: `MAP` — `questions` is a map of
  question name to question. Each question has a `type` and `instructions`:
  - `predicate` (aliases `boolean`, `noul`) — yes/no. Optional `criteria: {true: STRING, false: STRING}`
    describing what true and false mean (not supported by OpenAI, which rejects it). Answer:
    `{type, probability}`.
  - `choice` — pick one. `choices` is a `LIST<STRING>` or a `MAP` of choice to description. Answer:
    `{type, choice, confidence, probabilities}`.
  - `score` — rate on an ordered scale. `levels` is a `LIST` ordered lowest first, where each level is a
    `STRING` or a single entry `MAP` of level to description (a `MAP` as a whole is rejected as it would not
    retain the order). Answer: `{type, score, confidence, probabilities}`.

  The result is a map of question name to answer. An empty `questions` map returns `{}`, and a null `input`
  returns null.
- `ai.text.decide.providers()`
- `ai.text.classify(input, choices, provider, configuration = {})` :: `MAP {choice, confidence,
  probabilities}` — a single choice question. `choices` is a `LIST<STRING>` or a `MAP` of choice to
  description.
- `ai.text.score(input, levels, provider, configuration = {})` :: `MAP {score, confidence, probabilities}` —
  a single score question. `levels` is the same as for a decide score question.
- `ai.text.predicate(input, condition, provider, configuration = {})` :: `FLOAT` — the probability that the
  `condition` is true of the input.

`classify` and `score` have a default instruction ("Classify the input into one of the given options" /
"Score the input to one of the given levels") which can be overridden with an `instructions` `STRING` in
`configuration`. `predicate` has no default instruction since `condition` is the instruction; what true and
false mean can be described with `criteria: {true, false}` in `configuration` (rejected by OpenAI and Azure
OpenAI). Only the Bedrock and VertexAI decide providers take `vendorOptions`.

There is no `.providers()` procedure of their own for `classify`/`score`/`predicate`; use
`ai.text.decide.providers()`.

Providers: **Azure-OpenAI**, **Bedrock**, **OpenAI**, **Typesafe**, **VertexAI**.

OpenAI, Azure OpenAI and Typesafe have an endpoint that decides, and return probabilities. Bedrock and
VertexAI do not, so they answer through their structured output (`decide/provider/structured/StructuredDecide.java`,
delegating to the structured completion providers, with the same configuration except that a `chatHistory`
is ignored, as the questions are the whole conversation).
The probabilities from those two are **reported by the model** in its answer, so they are less calibrated than
the others. Options the model leaves out are given a probability of 0. Everything else is derived from them:
probabilities are normalised to sum to 1 per question,
`choice` is the most likely option, `confidence` is its probability, and a score is the expected 0-based index
of the level. The questions are asked in one request and answered by position (`q0`, `q1`, ...) as a question
name can be any string. The input is sent to the model as a JSON string, so that it cannot be mistaken for the
questions that follow it.

The tests of the decide functions are shared by every provider (`DecideProviders` in the test sources lists them).
Each provider has its own WireMock mappings that answer the same, so a test asserts the same result whichever
provider it runs with. To add a provider, add it to `DecideProviders` and add its mappings next to the others
in `src/test/resources/wiremock/{decide,classify,score,predicate}/mappings`. The mappings of the structured
output providers answer by position (`q0`, `q1`, ...), which for a map of questions in Cypher is not the order
it was written in. A mock cannot give a `confidence` of its own, so the fixtures use the highest probability.
### Text embeddings

- `ai.text.embed(resource, provider, configuration = {})` :: `VECTOR`
- `ai.text.embed.providers()`
- `ai.text.embedBatch(resources, provider, configuration = {})` :: `(index, resource, vector)` — batches a
  list, auto-splitting into sub-batches per provider token budget (`maxBatchSize()`).
- `ai.file.embedBatch(file, provider, configuration = {}, tokenCountLimit = null)` :: `(index, resource,
  vector)` — reads a local/URL file, optionally chunks it by token count, embeds each chunk.

Providers: **Azure OpenAI**, **Bedrock-Titan** (no server-side batching — Bedrock's embeddings API takes
one item at a time), **OpenAI**, **VertexAI**.

### Image embeddings
- `ai.image.embed(resource, provider, configuration = {})` :: `VECTOR` — `resource` may be base64 bytes, a
  `file:///` path, or an http(s)/ftp URL.
- `ai.image.embed.providers()`
- `ai.image.embedBatch(resources, provider, configuration = {})` :: `(index, resource, vector)`

Providers: **Bedrock-Titan**, **VertexAI**.

### Token utilities
- `ai.text.tokenCount(input, provider = "OpenAI", configuration = {})` :: `INTEGER`
- `ai.text.tokenCount.providers()`
- `ai.text.chunkByTokenLimit(input, limit, model = "ada", overlap = 0)` :: `LIST<ANY>` — pure local utility,
  no provider/network call.

Providers: **Bedrock** (Converse count-tokens), **OpenAI** (default — local jtokkit encoding, no network
call), **VertexAI**.

## Providers

| | Chat | Completion | Structured completion | Decide | Text embed | Image embed | Token count |
|---|---|---|---|---|---|---|---|
| Azure OpenAI | ✓ | ✓ | ✓ | ✓ | ✓ | | |
| OpenAI | ✓ | ✓ | ✓ | ✓ | ✓ | | ✓ (local) |
| Bedrock (Converse) | | ✓ | ✓ | ✓ | | | ✓ |
| Bedrock-Nova | | ✓ | | | | | |
| Bedrock-Titan | | ✓ (deprecated) | | | ✓ | ✓ | |
| Vertex AI | | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| Typesafe | | | | ✓ | | | |

"Decide" covers `ai.text.decide`, `ai.text.classify`, `ai.text.score` and `ai.text.predicate`.

**Azure OpenAI** — endpoint `https://<resource>.openai.azure.com/openai/v1` (overridable via the
`genai.azureopenai.baseurl` neo4j.conf key), auth is a plain bearer token (not the `api-key` header the
deprecated provider used). Config: `token`, `resource`, `model`, `vendorOptions`.

**Azure OpenAI** decide uses the same `/decisions` protocol as OpenAI (`OpenAiDecisions`), at
`/openai/v1/decisions` of the resource. Config: `token`, `resource`, `model`.

**OpenAI** — endpoint `https://api.openai.com/v1` (overridable via `genai.openai.baseurl`), bearer auth.
Uses the OpenAI *Responses* API shape (`output[].content[]`). The decide functions use the `/decisions`
endpoint (`TextDecide.Provider`, `ai/text/decide/provider/openai/OpenAiDecisions.java`), with questions sent as a list
and answers read from `answers[]`.

**Typesafe** — decide functions only (`ai/text/decide/provider/typesafe/Typesafe.java`). POST to
`https://api.typesafe.ai/v1/systemone`, bearer auth. Config: `token`, `model`. Differences
from the OpenAI provider that are worth knowing about:
- Questions are sent as a map keyed by question name, and answers come back keyed the same way.
- A predicate is a `noul` question and its answer is the `noul` number. `criteria` is `{true, false}`.
- A choice question's `criteria` is a map of choice to description; a choice with no description is sent with
  its own name as the description, as a criterion needs one.
- A score question's `criteria` is a list of plain strings, so a level with a description is sent as
  `"level: description"`. The answer's `probabilities` are keyed by index, and its `legend` holds the text
  that was sent for each index; the provider maps that back to the original level name, so the description
  never reaches the caller.
- The `usage` and `model` fields of the response are dropped.

**AWS Bedrock** — SigV4-signed requests to `bedrock-runtime.<region>.amazonaws.com`. Three variants:
- `Bedrock` (Converse) — the general-purpose API, works across model families; recommended over the others.
  Implements structured output via Bedrock's tool-use mechanism (forces a synthetic tool call whose
  schema is the caller's JSON schema).
- `Bedrock-Nova` — thin wrapper over the older per-model `invoke` endpoint with Nova's request/response
  shape. Completion only.
- `Bedrock-Titan` — also `invoke`-based; deprecated for completion (use Converse/Nova) but still the only
  Bedrock option for text/image embeddings.

Config: `accessKeyId`, `secretAccessKey`, `region`, `model`, `vendorOptions`.

**Google Vertex AI** — endpoint templated from `project`/`region`/`publisher` (default `google`)/`model`.
Auth is **either** `token` (OAuth bearer) **or** `apiKey` (query param) — exactly one must be set. Text
embedding automatically retries with a multimodal-style payload if the API rejects the first shape
("No embedding input is provided."). Has the largest default batch size of any embedding provider (no
client-side batch-splitting unless configured).

### Provider architecture

Providers implement `NamedProvider` (`util/provider/NamedProvider.java`) and are discovered via standard
Neo4j `@ServiceProvider`/`ServiceLoader` (`Services.loadAll(NamedProvider.class)` in
`GenAiPluginExtension.java`). `GlobalProviders` groups them by their Java provider-interface type (one per
feature) and validates that names are unique *within* each type — so `TextCompletion.Provider` and
`VectorEmbedding.Provider` can both register something named `"OpenAI"` without conflict, but two
`TextCompletion.Provider`s can't share a name. `ProviderRow` is the return shape for every `*.providers()`
listing procedure, built by reflecting over each provider's config POJO (`util/Parameters.java`) to split
required vs. optional fields and surface non-empty defaults.

**Adding a new provider**: implement the relevant `Provider` interface for the feature, annotate the class
`@ServiceProvider`, and it will be picked up automatically — no manual registration needed.

## Testing

Two independent test generations exist, with two different sets of credentials env vars — pay attention to
which one you're touching.

### Mocked tests (WireMock)

Non-`IT`-suffixed classes (`TextChatTest`, `TextCompletionTest`, `VectorEmbeddingTest`, etc.) run against a
hand-rolled `WireMockServer`, wired up per test class rather than through a shared extension:

```java
@ImpermanentDbmsExtension(configurationCallback = "configure")
class TextChatTest {
    void configure(TestDatabaseManagementServiceBuilder builder) {
        installPlugin(testDirectory); // from GenAITestExtension
        wireMock = new WireMockServer(options()
            .dynamicPort()
            .usingFilesUnderClasspath("wiremock/chat"));
        wireMock.start();
        builder.addExtension(new GenAiPluginExtension(
            new OpenAi(wireMock.baseUrl() + "/v1"), new AzureOpenAi()));
    }
}
```

- `dynamicPort()` picks a free ephemeral port per run — tests never hardcode a port.
- `usingFilesUnderClasspath("wiremock/<feature>")` points WireMock at
  `src/test/resources/wiremock/<feature>/mappings/*.json` (request/response stub definitions) and the
  sibling `__files/` directory (canned response bodies, often using WireMock's `response-template`
  transformer to parametrize text per-provider).
- The plugin's HTTP client is redirected to WireMock by constructing the provider class with the WireMock
  base URL instead of the real endpoint (Azure specifically goes through
  `GenAIConfig.instance().setProperty(GENAI_AZURE_OPENAI_BASE_URL, ...)` since its base URL is
  config-driven rather than constructor-driven).
- `GenAITestExtension` (`util/GenAITestExtension.java`) — despite the name, this is not a WireMock helper;
  it's just `installPlugin(...)` (builds and drops the plugin JAR) plus small assertion helpers.

To add a new mocked scenario: drop a new `mappings/*.json` (and `__files/*.json` if needed) into the
feature's `wiremock/<feature>/` directory and reference it from the test.

### Real-key integration tests

`*IT.java` classes call real provider APIs. They only run under `mvn verify` (plain `mvn test` excludes
`*IT` via `public/pom.xml` surefire config; failsafe picks them up on `integration-test`/`verify`). Each
provider's tests live in a `@Nested` class gated by `@EnabledIfEnvironmentVariable` — **if the env var is
absent, that nested class is skipped, not failed**, so `mvn verify` with no keys configured stays green.

Env var names are declared in `src/test/java/org/neo4j/genai/ai/Tokens.java` and used by the current-gen
ITs (`TextChatIT`, `TextCompletionIT`, `TextStructuredCompletionIT`, `TextAggregateCompletionIT`,
`TextAggregateStructuredCompletionIT`, `TextDecideIT`, `TextClassifyIT`, `TextScoreIT`, `TextPredicateIT`,
`TokenCountIT`, `VectorEmbeddingIT`, `ImageVectorEmbeddingIT`):

| Env var | Provider | Notes |
|---|---|---|
| `OPENAI_TOKEN` | OpenAI | API key |
| `TYPESAFE_TOKEN` | Typesafe | API key |
| `AZURE_OPENAI_TOKEN` | Azure OpenAI | API key |
| `AZURE_OPENAI_RESOURCE` | Azure OpenAI | resource name |
| `BEDROCK_ACCESS_KEY` | Bedrock | AWS access key id |
| `BEDROCK_SECRET_ACCESS_KEY` | Bedrock | AWS secret access key |
| `BEDROCK_REGION` | Bedrock | AWS region — read once access/secret key enable the class; no gate of its own |
| `BEDROCK_API_KEY` | Bedrock | declared but currently unused by any test |
| `VERTEX_TOKEN` | Vertex AI | OAuth access token, or an API key if `VERTEX_IS_API_KEY=true` |
| `VERTEX_PROJECT` | Vertex AI | GCP project id |
| `VERTEX_REGION` | Vertex AI | GCP region |
| `VERTEX_IS_API_KEY` | Vertex AI | `"true"` ⇒ treat `VERTEX_TOKEN` as an `apiKey`, else as an OAuth `token` |

Set these either in your terminal before running Maven:

```shell
export OPENAI_TOKEN=sk-...
export AZURE_OPENAI_TOKEN=... AZURE_OPENAI_RESOURCE=...
./mvnw verify -pl public/community/genai-plugin -Dtest=TextChatIT
```

or, in IntelliJ, on the JUnit run configuration's **Environment variables** field (⋯ button next to it opens
a multi-line editor) — set them there so the same credentials apply across repeated runs from the IDE
without re-exporting in a shell each time.

**Gotcha — a second, older set of env vars exists**: the deprecated `genai.vector.*` provider tests under
`src/test/java/org/neo4j/genai/vector/providers/*IT.java` (`DeprecatedOpenAIIT`, `DeprecatedBedrockIT`,
`DeprecatedVertexAIIT`, `DeprecatedAzureDeprecatedOpenAIIT`) predate `Tokens.java` and hardcode their own,
*differently spelled* env var names — `OPEN_AI_TOKEN`, `AWS_ACCESS_KEY`/`AWS_SECRET`, `VERTEX_AI_TOKEN`/
`VERTEX_AI_PROJECT_ID`, `AZURE_OPEN_AI_TOKEN`/`AZURE_OPEN_AI_RESOURCE` (plus three Azure deployment-name
vars: `AZURE_OPEN_AI_DEPLOYMENT_ADA/LARGE/SMALL`). Setting the current-gen var does **not** enable the
legacy IT, and vice versa — if you're testing `genai.vector.*` changes, check the specific `*IT` class for
its exact variable names rather than assuming they match the table above.

## Manual testing

To try a change against a real server, build the plugin JAR, drop it into a local Neo4j's `plugins/` folder
and allow the procedures to run.

1. Build the JAR (the shaded plugin JAR is `neo4j-genai-plugin-<version>.jar`; ignore the `original-`,
   `-sources`, `-javadoc` and `-tests` JARs next to it):

   ```shell
   ./mvnw package -pl public/community/genai-plugin -am -DskipTests
   ```

   The JAR ends up in `public/community/genai-plugin/target/`. If you only changed this module and the
   others are already built and installed, `-am` can be dropped.

2. Use a local Neo4j installation, either an unpacked distribution (for example the tarball built by
   `./mvnw package -DskipTests -Dspotless.check.skip -Dlicense.skip -Denforcer.skip -T1C`, see
   `.claude/CLAUDE.md`) or a downloaded one, and copy the JAR into its plugins folder, replacing any older
   copy:

   ```shell
   cp public/community/genai-plugin/target/neo4j-genai-plugin-*-SNAPSHOT.jar <neo4j-home>/plugins/
   ```

3. Update `<neo4j-home>/conf/neo4j.conf` so the plugin's procedures and functions are allowed to run.

   ```properties
   dbms.security.procedures.unrestricted=genai.*,ai.*
   ```

   Provider base URLs can be overridden by `genai.openai.baseurl` and `genai.azureopenai.baseurl`, in a `genai.conf` next to it.

4. Start the server (`<neo4j-home>/bin/neo4j console`), connect with `cypher-shell`, and check that the
   callables are registered:

   ```cypher
   SHOW FUNCTIONS YIELD name WHERE name STARTS WITH 'ai.' RETURN name;
   SHOW PROCEDURES YIELD name WHERE name STARTS WITH 'ai.' RETURN name;
   ```

5. Call them with a real key. Pass the key as a query parameter rather than inlining it (`:param token =>
   '...'` in `cypher-shell`), so it does not end up in the query log:

   ```cypher
   RETURN ai.text.classify(
     'I was charged twice for my order.',
     {billing: 'Payments, invoices and refunds', technical: 'Problems using the product'},
     'openai',
     {token: $token, model: '<model>'}) AS result;

   RETURN ai.text.score(
     'The whole site is down.',
     [{Low: 'Cosmetic'}, {Medium: 'Degraded'}, {High: 'Outage'}],
     'typesafe',
     {token: $token, model: '<model>', instructions: 'How severe is the issue?'}) AS result;

   RETURN ai.text.predicate(
     'Please fix this right now!',
     'Is the user expressing urgency?',
     'openai',
     {token: $token, model: '<model>'})
     AS result;
   ```

Stop the server before copying over a new JAR, as it is loaded at startup.

## Regenerating the callables manifests

`ShowCallablesTest` (`src/test/java/org/neo4j/genai/ShowCallablesTest.java`) is a golden-file test: for
each Cypher version it runs `SHOW FUNCTIONS`/`SHOW PROCEDURES` against a live database with the plugin
installed and diffs the result against the fixtures in
`src/test/resources/callables/{procedures,functions}/cypher{5,25}/*.json`.

There's no `-Dupdate`/`-Doverwrite` regeneration flag. After adding or changing a procedure/function:
uncomment the `System.out.println("Actual:\n" + ...)` debug line in the failing assertion, run the test,
copy the printed JSON into the corresponding fixture file (the test re-sorts by name before comparing, so
manifest ordering in the file doesn't matter), then re-comment the debug line before committing.
