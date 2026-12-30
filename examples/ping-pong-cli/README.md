# ping-pong-cli

A shell walkthrough creating two independent Cargo projects using the reiny CLI.
Build `reiny-cli` at the repository root and put `target/debug` on PATH first.

```sh
./run-all.sh
./05-run.sh
# Alternatively package the built deployment:
./06-bundle.sh
```

The numbered steps clean generated projects, run `reiny new` and `reiny init`,
add reciprocal schema dependencies, and build each project. Adding a dependency
does not write behavior: `03-add.sh` installs checked-in `templates/` with complete
named-port loops, leaf `main.yaml` files, and separate schema catalogs.

The root `deployment.yaml` composes the two projects, and its `cargo` provider builds
them. It builds with `--locked`: `reiny new` and `reiny init` have made each
`Cargo.lock`. They have also written a `deployment.yaml` into each project, which the
root does not read. Run starts the composition with `reiny run deployment.yaml`; bundle
packages that same manifest and reachable artifacts.

Generated `ping/`, `pong/`, and `target/` remain disposable. Checked-in files are
the root manifest, templates, scripts, and this walkthrough.
