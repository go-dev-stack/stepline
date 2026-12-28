# AGENTS.md

## Blank line above defer

A cleanup `defer` stands directly under the line that created what it
cleans up, with no blank line between them:

```go
ctx, cancel := context.WithTimeout(parent, timeout)
defer cancel()
```

```go
r.mu.Lock()
defer r.mu.Unlock()
```

```go
timer := time.NewTimer(wait)
defer timer.Stop()
```

The same holds when the cleanup is a function literal:

```go
timer := time.NewTimer(wait)
defer func() {
	timer.Stop()
	l.reg.remove(t)
}()
```

Every other `defer` has a blank line above it.

A `defer` that is the first statement of a block has no line above it and
needs no blank line.

The linter does not check this rule. The `defer` check of `wsl_v5` is off in
`.golangci.yml`, because it rejects a cleanup directly under its line.
Follow the rule by hand.
