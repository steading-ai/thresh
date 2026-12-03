# Conditionals

Buildkite decides whether a step exists in a build when the pipeline is uploaded, from its `if` expression or its `branches` filter, and the agent never evaluates either. Thresh does the same in `internal/pipeline/cond`, which takes an expression or a filter and the build's attributes and returns a boolean or a typed error. The reference is Buildkite's [Using conditionals](https://buildkite.com/docs/pipelines/configure/conditionals) and [Branch configuration](https://buildkite.com/docs/pipelines/configure/workflows/branch-configuration) pages (`buildkite/docs` b116c8fd), whose examples are the specs' cases.

## Grammar

The expression is the text after the agent's `pipeline upload` has interpolated it, so `$$` and `\$` in `pipeline.yml` have already become `$`.

```ebnf
expression  = or ;
or          = and , { "||" , and } ;
and         = comparison , { "&&" , comparison } ;
comparison  = unary , [ ( "==" | "!=" ) , unary
                      | ( "=~" | "!~" ) , regex
                      | "includes" , unary ] ;
unary       = { "!" } , primary ;
primary     = string | integer | "true" | "false" | "null"
            | array | variable | call | "(" , expression , ")" ;
array       = "[" , [ expression , { "," , expression } ] , "]" ;
variable    = name , { "." , name } ;
call        = "build.env" , "(" , expression , ")" ;
string      = '"' , { character | escape } , '"' | "'" , { character | escape } , "'" ;
escape      = "\" , ( "\" | '"' | "'" | "n" | "t" | "r" ) ;
integer     = digit , { digit } ;
regex       = "/" , pattern , "/" , [ "i" ] ;
name        = ( letter | "_" ) , { letter | digit | "_" } ;
```

Whitespace and line breaks separate tokens, and `//` starts a comment that runs to the end of the line. `!` binds tightest, then the comparisons, then `&&`, then `||`. A comparison doesn't chain: `a == b == c` is refused.

## Values

A value is a string, an integer, a boolean, `null` or an array. `false` and `null` are false and every other value is true, including `""`, `0` and `[]`; the expression's result is its truth.

- `==` and `!=` compare values of one type; values of different types are never equal, so `1 == "1"` is false.
- `=~` and `!~` match a string against the regular expression on their right. `null` matches nothing, so `null !~ /x/` is true.
- `includes` is true when the array on its left holds a value equal to its right. `null` holds nothing.
- `build.env(name)` is the build's environment variable `name`, or `null` when it isn't set.

## Variables

A step's `if` may use these variables; each is `null` when the build has no value for it.

- Strings: `build.author.email`, `build.author.id`, `build.author.name`, `build.branch`, `build.commit`, `build.creator.email`, `build.creator.id`, `build.creator.name`, `build.id`, `build.message`, `build.pull_request.base_branch`, `build.pull_request.id`, `build.pull_request.label`, `build.pull_request.repository`, `build.pull_request.requested_reviewer`, `build.pull_request.requested_team`, `build.merge_queue.base_branch`, `build.merge_queue.base_commit`, `build.scm.committer.email`, `build.scm.committer.name`, `build.source`, `build.source_event`, `build.source_action`, `build.tag`, `pipeline.default_branch`, `pipeline.id`, `pipeline.repository`, `pipeline.slug`, `organization.id`, `organization.slug`.
- Integers: `build.number`.
- Booleans: `build.pull_request.draft`, `build.pull_request.repository.fork`.
- Arrays of strings: `build.author.teams`, `build.creator.teams`, `build.pull_request.labels`.

A notification's `if` may also use `build.state`, `pipeline.started_failing`, `pipeline.started_passing` and `step.id`, `step.key`, `step.label`, `step.type`, `step.state` and `step.outcome`.

## Regular expressions

Patterns run on Go's `regexp` (RE2), whose matching time grows with the input's length times the compiled pattern's size, never exponentially. Parse refuses what Buildkite documents as unsupported: lookahead, lookbehind, backreferences, atomic groups, possessive quantifiers, conditionals, named groups, a pattern over 4096 bytes and a repetition count over 100. It also refuses a pattern that compiles to more than `cond.MaxProgram` (1000) instructions, which bounds the cost of each match.

## Limits

An expression is at most `cond.DefaultMaxLength` (4096) bytes unless the caller sets another limit, and nests at most `cond.MaxDepth` (64) operators and parentheses.

## Branch filters

`branches` is a list of patterns, space-separated in YAML. `*` matches any run of characters, `/` included, and a leading `!` negates. A branch passes when no negative pattern matches it and, if any pattern is positive, at least one positive pattern does. An empty filter passes every branch.

## Where Thresh differs from Buildkite

Buildkite's evaluator isn't public, so where the pages are silent Thresh chooses, and these choices are the divergences a pipeline could notice.

- **Truth.** The pages don't say which values are false. Thresh treats only `false` and `null` as false, so `!""` is false.
- **Errors at upload.** Thresh refuses at upload an unknown variable, a variable a step's `if` can't use (`build.state` and the notification-only variables), a regular expression on the left of `=~`, a chained comparison, and `=~` on a variable that isn't a string or `includes` on one that isn't an array. The pages don't say when Buildkite reports these.
- **Regular expression flags.** After the closing `/`, only `i` is accepted, the one flag the pages use. RE2's inline flags inside the pattern, such as `(?s)` or `(?m)`, are accepted.
- **Pattern size.** A pattern compiling to more than 1000 instructions is refused, a limit the pages don't have.
- **String escapes.** A string may escape only `\`, `"`, `'`, `n`, `t` and `r`, and may not span lines; the pages show no escapes.
- **Expression size.** An expression is at most 4096 bytes and 64 levels deep, limits the pages don't have.
- **Array literals and computed environment names.** `[...]` and `build.env(expression)` are accepted, though the pages show neither.
- **Wrong types at evaluation.** `build.env` of a value that isn't a string, or a match or `includes` on a value of the wrong type that only evaluation reveals, is an evaluation error rather than false.
- **`*` in branch patterns** matches across `/`, so `features/*` matches `features/a/b`; the page's examples don't say either way.
