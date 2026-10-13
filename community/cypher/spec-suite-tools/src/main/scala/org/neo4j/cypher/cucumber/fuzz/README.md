# Fuzzed expressions in `.feature` scenarios

A scenario can declare that some part of its query is "any expression of this type with this value",
and the framework substitutes a randomly generated Cypher expression that provably has that value.
One hand-written scenario then exercises many syntactically different expressions, a different set on
every run.

## The one idea everything rests on

```
seed value  ──(only value-preserving rewrites)──>  bigger expression, same value
```

Because every rewrite preserves the value, the framework **never has to evaluate Cypher** to know what
the generated expression yields. That is what lets ordinary exact-result tables keep working, and it is
the property to protect when adding rules: a rewrite whose soundness cannot be justified in one line
does not belong in the table.

## Writing one

```gherkin
  Scenario: [1] Literal seeded expression with an exact result
    Given an empty graph
    And **greeting** is any STRING expression equivalent to 'hello'
    When executing query:
      """
      RETURN **greeting** AS s
      """
    Then the result should be, in order:
      | s            |
      | **greeting** |
```

The full form is

    **name** is any [simple|deep] <CYPHER TYPE> expression [equivalent to <seed>]

and there is a table form for three or more declarations:

```gherkin
    And these fuzzed expressions:
      | name       | type            | shape  | equivalent to |
      | flag       | BOOLEAN         | simple |               |
      | personName | STRING NOT NULL |        | n.name        |
```

Notes on the surface syntax:

- Delimiters are `**name**`, not `<name>`, so that fuzzed names and Scenario Outline `Examples` columns
  occupy separate namespaces and may freely share a word. Cucumber substitutes anything of the form
  `<name>` matching a column before the glue ever sees the step.
- Types use Cypher's own notation, so nullability is a type modifier: `STRING NOT NULL`. Bare `LIST` is
  not legal; write `LIST<STRING>`.
- `equivalent to` is the only seeded/unseeded discriminator. With no `equivalent to`, an arbitrary value
  of the declared type is drawn for you.
- `NOT NULL` is only meaningful for an opaque seed. With a known value it is rejected rather than
  silently ignored.

## The pipeline

```
.feature file
   │
   ▼
Before hook ──> FuzzScenario.reset
   │              ├─> scenarioId = uri:line          (the seed's identity)
   │              ├─> tags                            (@fails guard, @sweep:<n>)
   │              └─> declarations = []
   ▼
declaration step ──> FuzzSpec  ──> shape (simple|default|deep) + type + NOT NULL
   │                    └─> FuzzTypeNotation parses the type with the REAL Cypher grammar:
   │                        it parses `null IS :: STRING` and keeps IsTyped.typeName
   └──────────────> FuzzSeed  ──> value parses?  ── yes ──> ValueSeed   (value known)
                                            └──── no ───> ExpressionSeed (opaque, e.g. n.name)
   ▼
When executing query: ──> fuzz.queryVariants(template)
```

### Inside generation

```
template query
   │
   ├─> mentions()      which declared names does THIS query actually use?
   │                   load-bearing: without it a query would generate a name
   │                   from another query's scope
   │
   ├─> FuzzScope.survey    **greeting** ─> __fzscope_greeting ─> parse ─> ScopeSurveyor
   │                       └─> variables in scope at that point, e.g. [n]
   │                           (the scope survey, never semantic analysis)
   │
   ├─> seedFor()       hash(uri:line#name#ordinal)  XOR  GlobalSeed
   │                                                      └─> random per JVM;
   │                                                          pin with -Dcucumber.cypher.fuzz.seed=<long>
   ▼
FuzzExpressions.generate(type, seed, budget)
   │
   │   budget in nodes: simple 3 │ default 8 │ deep 20      hard depth cap 6
   │
   │   hole denoting v ──> pick a weighted rule ──> bigger text still denoting v
   │                          │
   │                          ├─ universal movers   head([E]) · [E][0] · coalesce(null, E)
   │                          │                     {k: E}.k · CASE WHEN true THEN E ELSE junk END
   │                          ├─ per-type rules     STRING: reverse(reverse(E)), left(E + junk, n), trim(E) …
   │                          │                     INTEGER: E + 0, abs(E), -(-E), E % m …
   │                          │                     BOOLEAN, FLOAT, LIST, MAP similarly
   │                          └─ woven rules        coalesce(E, n) · head([E, n]) · [n, E][1]
   │                                                └─ the variable is NEVER evaluated, only placed
   │                                                   where it is discarded, because its type is
   │                                                   unknown and it may be null, a node or a list
   ▼
generated text ──> substituted back into the query
```

Every rule output and every hole fill is parenthesised unconditionally. Without it `RETURN 2 - **n**`
with `**n**` = `3 + 39` yields 38.

### Two substitution contexts, deliberately different

```
query docstring   **greeting**  ──>  (coalesce(('hello'), (n)))     the generated expression
result table      **greeting**  ──>  'hello'                        the seed, as the author wrote it
```

That asymmetry is the trick: the query gets something complicated, the assertion gets something known.
`**name.value**` is the explicit form of the table behaviour. A `**name**` in a table whose value is not
known throws rather than silently asserting nothing. `**name.expr**` is the mirror image for a query
docstring: it forces the generated expression explicitly, which is what a bare `**name**` already does
there, so it exists only for an author who wants that intent unambiguous alongside a nearby `.value`.

## Sweep mode

Runs the scenario's test query many times with independently generated expressions, for expression
coverage in a single run.

```
queryVariants ──> iteration 1 ── unmixed seed ──> exactly the non-sweep expression ──> ALL assertions run
                  iteration 2 ┐
                  iteration 3 ├─ splitmix64(seed ^ i·φ) ──> other expressions ──> only "did not fail"
                  iteration N ┘
```

Iterations 2..N are deliberately not asserted against the expected table: those rows are pinned to the
seed the author wrote, which only iteration 1 uses, and sweeping a write query leaves the graph diverged
after the first iteration. The check is plain "did not fail" rather than a classification of the error,
because `errorHierarchy` yields an empty chain for anything that is not a driver `Neo4jException`, so a
planner `IllegalStateException` — the crash class this exists to find — would classify as nothing at all.

Turning it on:

- `@sweep:25` on the scenario, which beats the property and keeps the IDE gutter button working. It
  cannot be committed: `FuzzSweepTagIsNotCommittedTest` fails if it is.
- `-Dcucumber.cypher.fuzz.sweep=25` as a JVM system property, for scripted runs. Note this is read with
  `Integer.getInteger`, so despite the prefix it does **not** work from `cucumber.properties`.
- `FuzzScenario.Debug.LogSweepQueries = true` to see what actually executed. A passing sweep is
  otherwise silent, so this is how you tell twenty variants from one that never ran.

## Guards

```
@fails scenario + declaration   ──> rejected   (whether it fails would depend on the seed)
  except @fails:parallel-runtime / @fails:read-only-user, allowed (decided by the query's own update
  clauses, never by the generator's pick -- see FuzzScenario.QueryShapeFailTags)
**name** in a table, no value   ──> rejected   (would silently assert nothing)
duplicate **name**              ──> rejected   (either meaning changes an earlier reference)
upper case name                 ──> rejected   (type notation like LIST<STRING> fills table cells)
@sweep committed to git         ──> rejected   (cost, and it evicts pooled query caches)
unresolved **word** in a query  ──> rejected   (a typo would otherwise reach the database)
```

## Where things live

| file | what |
|---|---|
| `FuzzTypes.scala` | `FuzzType`, `FuzzTypeNotation`, literal printing |
| `FuzzExpressions.scala` | the rule table and the generator |
| `FuzzScope.scala` | which query variables an expression may refer to |
| `FuzzScenario.scala` | per-scenario state, seeds, substitution, sweep counts |
| `CypherCucumberSteps.scala` | the declaration steps and both substitution call sites |
| `RegularCypherSteps.scala` | executes the variants, checks the sweep |
| `FuzzedExpressionAcceptance.feature` | worked examples of every form |

## Reproducing failures

Reproducing a failure: every failure path prints the concrete generated expression and
`reproduce with -Dcucumber.cypher.fuzz.seed=<seed>`. Editing a feature file rotates the seeds of
everything below the edit, since the seed is derived from the line number.
