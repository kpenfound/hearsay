# Vendored Dang SDK

The workspace loads `dang-sdk` from this directory. Its manifest loads the
adjacent `sdk-helpers` module through `../sdk-helpers`, so SDK generation does
not resolve a remote helper. Both modules use the built-in Dang runtime.
The workspace check selection and CLI/engine configuration are independent
of this bundle.

The source files are authored by the Dagger project and copied from these
exact upstream commits:

| Module | Upstream | Commit | Copied files |
| --- | --- | --- | --- |
| Dang SDK v1.0.1 | https://github.com/dagger/dang-sdk | `6dde4a9ca2cb598bf281ba36778d2428ad53aa48` | `dang-sdk.dang`, `mod.dang`, `mod-deps.dang`, `mod-engine.dang`, `dagger-module.toml` |
| SDK helpers v1.0.8 | https://github.com/dagger/sdk-helpers | `31dafd0c74d9a08faa00c09dce87a5af072e7a9d` | `main.dang`, `dagger-module.toml` |

These are the complete runtime module sources and manifests needed by this
SDK. Upstream workspaces, legacy manifests, development modules, fixtures,
design notes and lockfiles are outside that dependency closure. Neither
upstream archive contains a license file at its recorded commit. Upstream
source documentation and attribution are preserved.

Local source differences are limited to:

- Two `err: Error =>` patterns in `dang-sdk.dang` use `Error!`.
- Three `error: Error =>` patterns in the helper's `main.dang` use `Error!`.
- The SDK manifest's helper dependency points to `../sdk-helpers`.

The non-null patterns satisfy the Dang compiler's requirement that a type
pattern name the non-null type bound by its arm. They preserve the rescue
arm's result and error handling.

To update the bundle, fetch each module at an explicit commit and compare
its runtime files with these copies. Preserve applicable licenses and source
attribution, record the selected commits here, and review every local delta.
Keep the helper dependency local while this bundle is installed. Validate
with the workspace's configured CLI and engine:

```sh
dagger generate --no-apply 'dag://?generator=dagger-dang-sdk/generate' --progress=report
dagger generate -y 'dag://?generator=dagger-dang-sdk/generate' --progress=report
dagger check 'dag://?check=dagger-dang-sdk/generate/stale' --progress=report
```

Inspect the proposed changes before applying regeneration. Generated output
is written by the generator. The check must pass without modifying files.

A compatible published SDK/helper pair is preferred once verified. To use
one, set `modules.dagger-dang-sdk.source` in the root `dagger.toml` to that
SDK's versioned upstream reference, resolve its helper in `dagger.lock`, and
run the same preview and stale check. Remove this bundle only after that
path passes and its proposed generated changes have been reviewed.
