# AGENTS.md

## Blank line above defer

Every `defer` has a blank line above it.

Only two exceptions, each directly under the line it belongs to:

```go
ctx, cancel := context.WithTimeout(parent, timeout)
defer cancel()
```

```go
r.mu.Lock()
defer r.mu.Unlock()
```

Every other `defer` keeps the blank line, also a deferred function literal
and a `defer` that uses a variable from the line above:

```go
timer := time.NewTimer(timeout)

defer timer.Stop()
```

A `defer` that is the first statement of a block has no line above it and
needs no blank line.

The linter does not check this rule. The `defer` check of `wsl_v5` is off in
`.golangci.yml`, because it cannot allow only the exceptions. Follow the rule
by hand.
