# 0017. The first console is read-only HTML

## Status

Accepted

## Context

An operator looking at a durable iterator needs the same facts the HTTP API already returns: which groups are running, how far the cursor has committed, who is consuming, what is quarantined, and what a reconcile epoch did. A second client that parsed Prometheus text, or a desktop app with its own store, would drift from `/v1`.

The console also has to stay out of the mutation path. Pause, resume, drain, redrive, create, and delete already have CLI commands and bearer-token routes. A page that posted those actions would need a second token, a confirmation, and an audit story this release does not have.

## Decision

The console is HTML rendered by the server, not a desktop app. Templates are Askama. Navigation is htmx 2.0.4, vendored as `htmx.min.js` with its 0BSD license and a SHA-256 test. Styles are Tailwind utilities compiled ahead of time into `console.css`. The server build does not run Node, and there is no WebAssembly. CI rebuilds that file from `crates/diavasi-core/ui/console.css` and fails if the committed CSS drifted. Templates keep the compiled utility classes.

The `console` feature is off by default on the `diavasi-core` library, so a library user does not compile Askama. The `diavasi` binary enables the feature by default, so `cargo install`, release archives, and Homebrew ship it. The process still does not serve the console unless `--console` or `DIAVASI_CONSOLE` is set. `--bind` is not limited to loopback. A non-loopback bind exposes this read view to anyone who has the admin token, because the console uses that same token. A binary built without the feature exits at startup when the flag is set, and the error names the feature. With the flag off, `/console` is 404.

Two route sets share the control-plane listener:

- Public, no token: `GET /console`, `GET /console/{*path}`, and `GET /console/assets/*`. The shell is a frame, a token form, and empty content. It contains no group names and no record bodies.
- Token required: `GET /console/fragments/*`. The handler calls the same `ControlService` methods as `/v1`. It does not read the store itself. The header is `Authorization: Bearer`, the same token as `/v1`. A rejected token is 401 and a short fragment that says so.

The token stays in a JavaScript variable. It is not posted, not stored, and not put in the query string. htmx `configRequest` adds the header. `historyCacheSize` is 0 and `refreshOnHistoryMiss` is false. The Back button loads the fragment with `htmx.ajax`, which does run `configRequest`. Links are `hx-get` with `hx-push-url` to the matching `/console/...` path.

The console issues only GET and HEAD. Other methods are 405. Responses carry `Content-Security-Policy: default-src 'self'; script-src 'self'; style-src 'self'; frame-ancestors 'none'`, `X-Content-Type-Options: nosniff`, and `Referrer-Policy: no-referrer`. There is no CORS header.

Templates do not use `|safe`, `hx-on`, `hx-vars`, or `js:` values. Source text is escaped by Askama after a display helper turns non-printable bytes into visible escapes. The shell's `htmx-config` meta sets `includeIndicatorStyles`, `allowEval`, `allowScriptTags`, and `selfRequestsOnly`.

Badges are one function, shared with the TUI's cursor text so the two clients do not invent different words. First match wins: Failed lifecycle or Failed outcome; Aborted; waiting for a consumer; Paused; Draining; Completed; Completed with exceptions; Exhausted, shown as Finishing; Stopped; otherwise Running (Active, Starting, Running, Recovering). Aborted and Finishing are recorded here because they are not the lifecycle name.

A later release can wrap this server in Tauri. It should not grow a second UI stack to do that. Actions, scoped tokens, charts, websockets, client addresses, payload views, and `config_json` stay out of this console. Where a later release would put pause, resume, drain, or redrive, the page shows the CLI command as text.

## Consequences

Operators open a browser to the same process they already run. Library crates stay free of the template engine. A stolen console page cannot change a group. The cost is a polling GET, bounded by the one-second summary cache and by pausing the poll while the tab is hidden.
