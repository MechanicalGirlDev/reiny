# ping-pong-service

Typed SDK request/response services remain supported inside namespaced modules.
The root `schema.yaml` catalog defines Add and Sum under `schema.shared_types`; `schema.services.Adder` maps
the request alias to the response alias and generates `impl reiny::Service for Add`.
The calc app declares an `adder` RPC output with request `calc.Add` and response
`calc.Sum`; asker declares the matching RPC input. The project wires that input
explicitly to `calc.adder`.

Calc opens its named RPC server before readiness and returns Sum or an
overflow error. Asker uses the named caller timeout and sends a request once per second.
The named caller resolves the wired calc source rather than guessing
a process ID. Service errors distinguish `NoReply`, `Timeout`, and `Remote`.

## Run

From this independent Cargo workspace:

```sh
cargo build --locked
reiny run deployment.yaml
```

The `cargo` provider of the root builds the binaries with the `dev` profile. Each module
has its own `main.yaml` with its ports and binary; `deployment.yaml` says how they run. Module
paths determine identities under the deployment namespace. Ports are created synchronously;
`cloudy.ready()?` is called only after every named port has been created.
