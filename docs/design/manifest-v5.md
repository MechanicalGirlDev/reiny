# deployment manifest v5（設計案）

> **v5 の構文はまだ実装されていない。** ここに書く v5 の YAML・生成 API・CLI フラグは今の reiny では動かない。
> 新しい名前はすべて**提案**（§10）。基準は reiny `716355d`。`file:line` はこの時点の値。

## 0. 要点

- leaf は**インターフェースと実装**だけ。**どう・どこで動かすか**は root。**ビルド**は Cargo。
- ポートの型・名前は leaf に一度だけ書き、Rust と FFI 言語の型付きポートはそこから生成する。
- engine は SDK に内蔵されない前提。root が `engine:` で明示し、バイナリとの不一致は起動前に止める。
- 読むのは `version: 5` だけ（3/4 は拒否）。RMW より先に入れる。

```
現状 (version 3 / 4)                          提案 (version 5)

root main.yaml                                root main.yaml
├ deployment / domain                         ├ deployment / domain
├ providers: type, bin_dir,                   ├ engine / engine_config
│            zenoh_config, connect            ├ providers: bin_dir | cargo
├ component_hosts / placement                 ├ hosts
└ modules: source, in{from}, out{type},       └ modules: source, in, provider, restart,
   │       providers, config, args               │       on_failure, kind, host, config…
   ▼                                             ▼
leaf main.yaml                                leaf main.yaml
├ in / out（型+方針+kind+semantics）          ├ in / out（型+方針）──▶ reiny-build ──▶ 型付きポート
├ run: bin, provider, restart, on_failure,    └ impl: bin | component
│      kind, companions, config, args
├ build: type, package, profile, features…    Cargo.toml: ビルドと leaf の場所
├ component / resources / owned_children
└ (Rust 側で port 名と型をもう一度手書き)     engine crate: アプリのバイナリが依存して選ぶ
```

### 各ファイル・層の責任

| 場所 | 決めること | 書かないこと |
| --- | --- | --- |
| leaf `main.yaml` | ポート（名前・型・通信方針）、実装（bin か component） | 再起動、provider、engine、ビルド、設定ファイル |
| composite `main.yaml` | 子の `source`、子同士の配線、公開する出力 | 実行のしかた一切 |
| root `main.yaml` | deployment の識別、engine、実行ファイルの出所、配置、配線、インスタンスごとの設定と実行方針 | ポートの型・方針 |
| `Cargo.toml` | 依存（engine crate を含む）、feature、codegen 対象の leaf | 実行方針 |
| `schema.yaml` | proto と型カタログ（今回は変更なし） | 配線 |
| engine crate | engine 固有の設定ファイルの文法と解釈 | manifest の文法 |
| アプリのコード | どの engine を使うか、どのポートをいつ開くか | ポート名と型の再宣言 |

### 残る妥協（承認前に見てほしいもの）

1. **型の事実が 2 か所に残る。** `schema.yaml` の型カタログ、`projects.<pkg>.types`、`services` の request/response 対は leaf の `in`/`out` と重なる。schema.yaml の変更は別設計にする。
2. **root は短くならない。** `provider` と `config` はインスタンスごとの事実なので繰り返す。character-engine の root は 67 → 87 行（12 ファイル合計は 173 → 163 行）。利点は行数ではなく責任の分離。
3. **Git source を v5 の文法から外す。** どの利用者も例も使っていない。実装済みの機能を落とすので要判断（§11-1）。
4. **MCU の静的ポート表（`compile_ports`、`from` 付き version 3）は別形式のまま。** v5 の leaf には `from` が無く、統合できない（`reiny-build/src/ports.rs:165`）。
5. **利用者がリポジトリ内の例だけのキーが残る。** `hosts`/`host`/`component`/`revision`（component-placement）、`companions`/`owned_children`/`kind`（owned-child）、composite（ping-pong-relay）。Rust の hosting / owned child API と決定事項 3 のため残す。
6. **composite の子には実行設定を書けない。** 使う人がいないため。子は既定値で動き、provider が 2 個以上ある root では composite を使えない。必要になれば call の下にキーを足せる。
7. **`companions` と `owned_children` に同じ `driver` が 2 回出る**（バイナリ名と子の名前空間という別の意味だが、例では同名）。
8. **`reiny plan --json` は旧名（`run`、`provider.type`）のまま。** character-engine の CI がこの形を読んでいる（§8）。

## 1. 複雑になった理由

- **1 つの構造体が 3 役。** `ModuleManifest`（`reiny-launch/src/modules/model.rs`）が root・composite・leaf を兼ね、どのキーがどこで許されるかは実行時検査（`modules/validation.rs:68-`）で決まる。
- **leaf に 4 種類の関心が同居。** インターフェース、実行ファイル、実行方針（`restart` など）、ビルド（`build`）。
- **同じ事実を複数回書く。** `run.bin` と `build.package`。ポート名と型は YAML と Rust（`cloudy.input::<T>("name")`）の両方。humanoid-system の `hs-physics` は 2 つの manifest に、`manifest` のパス以外同じ `build` ブロックを持つ。
- **機能追加のたびにキーが増えた。** 0.9 の `config_assets`、未リリースの `component` / `component_hosts` / `placement`（version 4）、`build.type: command`。
- **engine 固有の設定が汎用の provider にある**（`zenoh_config`、`connect`）。

## 2. 目標と非目標

目標: §0 の分離。短い書き方。書き間違いをコンパイルか起動前に検出。
非目標: wire 形式・key の変更、module bindings / report の形の変更、型からの自動配線、RMW、ROS ノードの管理、include などの新しい再利用機能、`schema.yaml` の再設計。

## 3. 利用者の実測

`version` を持つ manifest を YAML として解析して数えた。

| | humanoid-system (HS) | adachirei-programs (AP) | character-engine (CE) | reiny `examples/` |
| --- | --- | --- | --- | --- |
| ref | `spec/implementation` `6c0a8db` | `main` `4b85920` | `main` `bc2d98a` | `716355d` |
| reiny | rev `35694bf` | rev `35694bf` | `=0.11.0` | workspace |
| manifest（うち root） | 14 (4) | 8 (8) | 12 (1) | 38 (13) |
| leaf の port | 62 | 0 | 35 | 52 |
| 　うち `type` だけ | 31 | 0 | 13 | 38 |
| call の配線（`from`） | 54 | 185 | 17 | 29 |
| 　うち要素 1 個の list | 38 | 169 | 0 | 0 |
| `qos` / `buffer` | 23 / 4 | 0 / 0 | 16 / 2 | 0 / 0 |
| `replay` / `retention` | 4 / 3 | 0 / 0 | 0 / 0 | 3 / 3 |
| port `kind: rpc` | 0 | 0 | 4 | 8 |
| `run.restart` / `on_failure` / `kind` | 4 / 4 / 0 | 0 | 8 / 0 / 0 | 7 / 0 / 1 |
| `run.config` / `config_assets` / `args` | 4 / 2 / 1 | 0 | 0 | 1 / 0 / 0 |
| call `config` / `config_assets` | 5 / 5 | 16 / 8 | 11 / 0 | 0 |
| `build` | 2（`profile: dev`） | 0 | 0 | 22 |
| `companions` / `owned_children` | 0 | 0 | 0 | 1 / 1 |
| `component` / `component_hosts` / `placement` | 0 | 0 | 0 | 2 / 1 / 1 |
| `zenoh_config` | 0 | 0 | 0 | 2 |
| call の `type` 断言 / `out` | 0 | 0 | 0 | 18 / 16 |
| `connect` / `transport` / `semantics` / `resources` / call `providers` / Git source / `type: command` | 0 | 0 | 0 | 0 |

`build.features` / `default_features` / `locked` は examples に 19〜22 件あるが、値はすべて既定値。

### manifest 層への依存（Rust API への依存とは別）

| 利用者 | Rust API | manifest 層 |
| --- | --- | --- |
| HS | `ComponentHost`、`ComponentRegistry`、`ProcessHost`、`ProcessStepOwner`、`StepGraph`、`ZenohSource::File` | `ModuleBindings` を 13 ファイルで手組み。`reiny-launch` は使わない。`hs-physics` は bindings 必須（`hs-physics.rs:19`）。`tools/check_layout.py` が `main.yaml` を読む |
| AP | `reiny::job`、`ZenohSource::File` | `ModuleBindings` を手組み。`reiny-launch` は使わない |
| CE | named port API | **`reiny plan --json` の出力を `crates/check-wiring.sh` が検証**（`nodes[].run.*`、`provider.type` / `bin_dir`、`bindings`、`connections`） |

**AP の deployment.yaml 8 本は今の `main` では解決できない。** `source` が `crates/nodes/hs-controller/profiles/…` を指すが AP に `crates/` は無く、pin 先の HS `16a12cf` でもこの profile は削除済み（HS `f80686d8`）。`source-project.yaml` と `migration/projects.toml`（sha256 で追跡）からの参照は残る。書き換えると移行台帳の検証に響くので、**AP は変換対象にしない**ことを勧める（§11-2）。

### 古い利用者

| repo（default branch の SHA） | 依存 | manifest | 影響 |
| --- | --- | --- | --- |
| rancher `8eb9d9f` | `reiny-launch = "0.8.0"` をライブラリ利用 | version 2 の fixture | 版固定なので今は無し。上げるときに `ModuleManifest` を使う `src/main.rs` の修正が必要 |
| sutera `6b27b99` | `reiny = "0.7.0"` | version 1 の例 | 版固定なので無し |
| sviz `bb2e97a` | `reiny = "0.7.0"` | schema のみ | 版固定なので無し |

## 4. 現行フィールドごとの判断

「Rust API」は、YAML から消しても Rust 側に要るかの確認結果。

| 現行 | 判断 | v5 | 理由 / Rust API |
| --- | --- | --- | --- |
| `version` | 保持 | `5` | |
| `deployment`, `domain` | 保持 | root | HS/AP が使用 |
| `providers.*.type` | **削除** | — | 残る値は `process` だけ。`plan --json` には出し続ける |
| `providers.*.bin_dir` | 保持 | root | 全利用者 |
| `providers.*.zenoh_config` | **移動** | root `engine_config`（call / host で上書き） | engine の設定。`ProviderSpec` の public field は消える |
| `providers.*.connect` | **削除** | — | YAML 利用 0。engine の設定ファイルに書ける。zenoh engine の `--connect` 引数は残す |
| artifact provider, `resources.*`（`type`/`provider`/`source`/`sha256`） | **削除** | — | YAML 利用 0、利用者のコードに参照なし。`ResourceSpec` は `reiny-launch` の public 型なので破壊変更 |
| `modules.*.source`（local） | 保持 | 同じ | |
| `source: {git, …}` | **外す** | — | 利用 0。§11-1 |
| `modules.*.providers`（slot 読み替え） | **削除** | `modules.*.provider` | 利用 0 |
| `modules.*.in.<p>.from` | 短縮 | `p: child.port` / list | |
| `modules.*.in.<p>.type`, `modules.*.out` | **削除** | — | 型は leaf にある。断言は二重記述 |
| `modules.*.config` / `config_assets` / `args` | 保持 | root の call | 上書きではなく唯一の記述場所になる |
| `run.bin`, `run.companions` | 移動 | `impl.bin`, `impl.companions` | 実装。`bindings.executables` は不変 |
| `owned_children` | 移動 | `impl.owned_children` | 実装の分割。`bindings.children` を SDK が使う（`managed/owned.rs:100`） |
| `run.provider` / `restart` / `on_failure` / `kind` | 移動 | root の call | 実行方針 |
| `run.config` / `config_assets` / `args` | **削除** | root の call | leaf の既定値をやめる。HS の 4 本を直す |
| `build.type: cargo`, `manifest`, `package`, `cwd` | **削除** | 導出 | §6 |
| `build.profile` | 移動 | `providers.*.cargo.profile` | HS が `dev` を使う |
| `build.features` / `default_features` / `locked` / `target` / `env` | **削除** | — | 非既定値の利用 0。必要になれば `[package.metadata.reiny]` に足す。`locked` は常に true。`CargoBuild`（public）は残す |
| `build.type: command` | **削除** | — | 利用 0。`BuildSpec::Command` も消す（利用者は `reiny-launch` をこの版で使っていない） |
| `component.factory` / `factory_revision` | 移動・短縮 | `impl.component` / `impl.revision` | host 登録との照合に必須（`modules/hosted.rs:15`） |
| `component.config` / `config_assets` | 移動 | root の call | |
| `component_hosts.*`（`provider`/`bin`/`on_failure`） | 改名 | `hosts.*` | |
| `component_hosts.*.build` / `restart` / `transport` | **削除** | — | build は provider から。restart は `manual` しか許されない。`transport` は利用 0（Rust の `ComponentTransport` は残す） |
| `placement` | 移動 | `modules.*.host` | 名前空間の全文字列をやめる |
| leaf port `type` / `response` / `qos` / `retention` / `replay` / `buffer` | 保持 | 同じ（`type` だけなら短縮） | 契約。`EndpointContract` 不変 |
| port `kind` | **削除** | `response` があれば RPC | 同じ事実の二重記述。Rust の `PortKind` は残る |
| port `semantics` | **削除** | — | YAML 利用 0。`EndpointContract.semantics` は HS のコードが使うので残す。YAML には後で足せる |
| composite `in` | **削除** | — | 利用 0（relay の `in: {}` のみ）。後で足せる |
| composite `out.<p>.from` | 短縮 | `p: child.port` | relay が使用 |
| root `out` | **削除** | — | 受け取る親がない（使用は relay の例のみ） |

## 5. v5 の文法

### leaf

```yaml
version: 5
impl:                          # bin か component のどちらか一方
  bin: host                    # Cargo の bin 名
  companions: [driver]         # 任意
  owned_children:              # 任意
    driver: {outputs: [state]} # inputs / outputs は現行名のまま
in:
  ping: ping.Ping                                       # 短い形: 型だけ
  tick: {type: ctrl.TimerTick, buffer: {latest: 1}}     # 長い形: 型 + 方針
  add: {type: math.Add, response: math.Sum}             # response がある = RPC
out:
  state: {type: owned.State, retention: last}
```

```yaml
version: 5
impl: {component: sender, revision: "1"}
out: {data: placement.Tick}
```

- `name: T` は `name: {type: T}` に展開する。**`type` しかない長い形はエラー**（書き方を 1 つにする）。
- `in` に書けるのは `response`, `replay`, `buffer`、`out` は `response`, `qos`, `retention`（現行の方向検査のまま）。

### composite

```yaml
version: 5
modules:
  ping: {source: ../ping}
  relay:
    source: ../relay
    in: {ping: ping.ping}
out:
  relayed: relay.relayed
```

call に書けるのは `source` と `in` だけ。`modules` を持つ定義は `impl` も `in` も持てない。

### root

```yaml
version: 5
deployment: demo                 # 必須
domain: lab                      # 任意。既定は deployment
engine: zenoh                    # 必須。engine の ID
engine_config: zenoh.json5       # 任意。既定の engine 設定ファイル
providers:                       # bin_dir か cargo のどちらか一方
  built: {bin_dir: target/release}
  dev: {cargo: {profile: dev}}   # cargo: {} は release
modules:
  sensor:
    source: apps/sensor
    provider: dev                # provider が 1 個だけなら省略できる
    restart: on_failure          # manual(既定) | on_failure | always
    on_failure: report           # report(既定) | suspend_deployment
    kind: service                # service(既定) | task
    config: sensor.toml
    config_assets: [calib.yaml]
    args: ["--rate", "100"]
    engine_config: sensor-zenoh.json5
  control:
    source: apps/control
    provider: built
    in:
      state: sensor.state                    # 単一
      command: [ui.command, auto.command]    # fan-in は 2 要素以上の list
  ui: {source: apps/ui, provider: built}
  auto: {source: apps/auto, provider: built}
```

component を使う root は `hosts` を足し、各 call が `host` を指す。

```yaml
version: 5
deployment: hosted
engine: zenoh
providers:
  process: {bin_dir: target/release}
hosts:
  motion: {bin: motion-host, on_failure: suspend_deployment}   # provider も書ける
modules:
  control: {source: apps/control, host: motion, config: control.toml}
```

- component の call は `host` が必須で、`provider` / `restart` / `on_failure` / `kind` / `args` / `engine_config` は書けない（host 側の事実）。bin の call に `host` は書けない。
- 要素 1 個の list はエラー。`in` のキーは leaf の `in` と完全一致（現行 `modules/load.rs` の規則）。
- 現行どおり、`run` と `component` の混在は不可。
- `{from: …}` 形式は受け付けない（no-alias）。

### 後で ROS ノードを足せること（設計はしない）

```yaml
version: 5
impl: {bin: scan-filter}
in: {scan: sensors.Scan}
ros:                      # 追加される節。topic → port。書いた topic だけ通す（strict が既定）
  /scan: scan
```

`ros:` はトップレベルのキーの追加、colcon などの起動方法は `impl` の新しい variant の追加で済み、既存の文法は変わらない。open の opt-in の書き方は ROS 側の設計で決める。

## 6. 解決規則

**パス。** `source` はそれを書いたファイルからの相対。root の `engine_config` / `bin_dir` / call の `config` は root からの相対。`config_assets` は選んだ config の親からの相対（現行どおり）。

**上書き。** `engine_config` は「call / host の値 → root の値 → 無し」で**置き換える**（merge しない）。`--release` は `cargo` provider の profile を、`--bin-dir` は `bin_dir` provider の場所だけを上書きする（現行 `modules/plan.rs:171` と同じ）。

**bin → package。** 決定事項の「build を YAML から外す」は、**そのままでは通らない**。今は `build` の有無が「ビルドする / ビルド済みを使う」を決めている（`materialize/planning.rs:20`）。名前から推測すると、CE のビルド済み運用が黙ってビルドに変わる。最小の変更として **provider に出所を書く**。

- `bin_dir`: ビルド済み。Cargo を一切見ない。CE の同名バイナリ（`discord` / `twitter` / `tweet-gen`）は今どおり provider を分けて区別する。
- `cargo`: **leaf のディレクトリから上に**最初の `Cargo.toml` を探し、`cargo metadata --no-deps` でその workspace の member から同名の bin target を探す。ちょうど 1 個でなければエラー（候補を表示）。全体で一意である必要はない。`hosts.*.bin` は root のディレクトリから探す。`companions` は主 bin と同じ workspace。
- 実行するのは `prepare` / `apply` だけ。`plan` は今どおりビルドも Cargo 実行もしない。
- feature は Cargo の既定。`required-features` を持つ bin は v5 の `cargo` provider では扱えない（利用 0。必要になれば `[package.metadata.reiny]`）。

## 7. 型付きポートの生成

### reiny-build が leaf を見つける方法

`compile()` が次を読む。`schema.yaml` の探索は変えない。

```toml
# Cargo.toml — main.yaml が package 直下に 1 本だけなら不要
[package.metadata.reiny]
leaves = ["sender/main.yaml", "receiver/main.yaml"]
```

- 未指定なら `<package>/main.yaml` に `impl` があればそれ（root manifest は `impl` が無いので無視）。
- bin 名 / component 名は leaf の `impl` から読む（対応表を Cargo.toml に書かない）。
- **1 package に複数 bin**: leaf を並べ、`ports::<bin か component 名>` に分ける。
- **1 bin に複数 manifest**（`hs-physics` の `main.yaml` と `profiles/scene-only/main.yaml`）: ポートが最も多い 1 本だけを `leaves` に入れる。variant はその部分集合にする。同じ名前を指す leaf が 2 本並んだらエラー。
- 型の FQN が `schema.yaml` のカタログに無ければビルドエラー。leaf は `rerun-if-changed`。

### Rust

開くのは**ポートごと**にする。全ポートをまとめて開く構造体は作れない。owned child に委譲したポートは開くと拒否され（`managed/ports.rs:55-60`）、variant leaf には存在しないポートがあるため。

```rust
// 生成物（抜粋・提案）
pub mod ports {
    pub mod ping {
        pub mod input {
            pub fn pong<H: ::reiny::PortHost>(h: &H)
                -> ::reiny::Result<::reiny::Subscriber<crate::exported_types::Pong>> {
                h.input("pong")
            }
        }
        pub mod output { /* pub fn ping(h) -> Publisher<Ping> */ }
    }
}
```

```rust
#[reiny::main(engine = reiny_engine_zenoh::Zenoh)] // 構文は refactor/engine-crates で実装中の案
async fn main(cloudy: ModuleContext) -> reiny::Result<()> {
    use crate::ports::ping::{input, output};
    let mut pong = input::pong(&cloudy)?;
    let ping = output::ping(&cloudy)?;
    cloudy.ready()?;
    // …
    Ok(())
}
```

- `PortHost` は `ModuleContext` と `ComponentContext` の両方に実装する（両者は同じ `input` / `output` / `rpc_client` / `rpc_server` を持つ）。
- RPC は `rpc_client::<Req>` を呼び、leaf の `response` が `<Req as Service>::Response` と一致することをコンパイル時に assert する。
- component には `ports::<name>::REVISION` も生成し、factory 登録がそれを使う（revision を書くのは YAML だけになる）。
- ポート名は snake_case の識別子にする（CE の `TimelineRequest` → `timeline_request`）。衝突はエラー。
- 文字列版の API は残す。

### FFI（Python の例）

Python には Cargo の build が無いので、同じ解決ロジックを `reiny generate ports --lang python apps/ping/main.yaml`（提案）で呼ぶ。

```python
# 生成物（提案）。fingerprint は reiny-build が descriptor から計算した値
def input_pong(session: "reiny_ffi.Session") -> "reiny_ffi.Subscription":
    return session.subscriber("pong", "ping.Pong", 0x0123456789ABCDEF)
```

payload は bytes のまま。UniFFI の `Session` に RPC は無い（`reiny-ffi/src/lib.rs`）ので、RPC ポートは生成せず、その旨を出力する。

### 起動時の検証はどう変わるか

`ready()` の「bindings と実際に開いたポートの照合」（集合・型・方針・fingerprint）は**変えない**。方針は引き続き bindings から来る。変わるのは、名前・方向・型の書き間違いがコンパイルエラーになる点。YAML を変えて再ビルドしていないバイナリは今どおり `ready()` で落ちる。

## 8. engine

前提（決定済み）: `reiny → reiny-engine ← reiny-engine-{zenoh,link,iceoryx2}`。`reiny` は zenoh に依存せず、`ZenohSource` と zenoh の設定は `reiny-engine-zenoh` が持つ。アプリのバイナリが engine crate に依存して選ぶ。これらの crate は `716355d` にはまだ無い。

### manifest の書き方

| 案 | 例 | 評価 |
| --- | --- | --- |
| **A（推奨）** | `engine: zenoh` + `engine_config: file` | manifest に engine 固有のキーが出ない。engine を足しても文法不変。ID は 1 か所 |
| B | `engine: {zenoh: {connect: […]}}` | engine 固有キーが manifest 内に現れ、上書き時に ID を繰り返す。中の相対パスを凍結できない |
| C | provider に残す | 「実行ファイルの出所」と通信が混ざる。決定事項 8 に反する |

- 1 deployment の engine は 1 種類。設定だけはインスタンス / host ごとに変えられる（component-placement は実際に 2 種類使うので、**root に 1 個だけでは足りない**）。
- 設定ファイルの中身は engine crate のもの。launcher はパス解決・凍結・digest・bundle 再配置だけする。
- `connect` は移さず削除する（利用 0）。

### プロセスへの渡し方

| 案 | 評価 |
| --- | --- |
| **A（推奨）: 引数 `--engine <id>` と `--engine-config <abs>`** | 今の `--zenoh-config` の置き換え。bindings の形が変わらない |
| B: `ModuleBindings` に入れる | HS/AP が struct を手組みしているので壊れる。`reiny-core`（no_std）に engine が入る |
| C: 環境変数 | 子プロセスに黙って継承される |

- バイナリ側は `--engine` が自分の engine と違えば、engine を開く前に終了する。
- owned child には親が同じ 2 引数を渡す（今の `child_zenoh_config` の置き換え、`runtime/mod.rs:317`）。
- hosted component は今の host protocol で渡す。`TransportSettings::RoutedZenoh`（`deployment/hosted/assignment.rs:75`）の engine 中立化は engine 分割側の作業で、zenoh の設定ファイルに `connect` / `listen` / `scouting` しか書けない制限（同 `:58`）は残る。

### 不一致を起動前に検出する

| 案 | 起動前 | ビルド済みバイナリ | 欠点 |
| --- | --- | --- | --- |
| 自己申告のために実行する（`--reiny-describe`） | ○ | ○ | 未対応の古いバイナリは無視して**本当に起動する**。実機では不可 |
| **バイナリに埋めた目印を読む（推奨）** | ○ | ○ | launcher がファイルを走査する |
| `cargo metadata` の依存を見る | ○ | × | 複数 engine に依存するとどれを使うか分からない |
| Cargo.toml に申告 | ○ | × | コードとずれる |
| 子が `--engine` を検査する | × | ○ | spawn 後。ただし確実 |

推奨は**目印 + 子の検査**。

- `#[reiny::main(engine = …)]` が `#[used] static` で `\0reiny-engine:v1:<id>\0` を埋める。マクロを使わないバイナリ用に `reiny::declare_engine!(…)`。
- `prepare` / `apply` が主 bin と host の bin を走査し、目印が無い・複数・`engine` と違う、なら起動せずエラー。companion は目印がある場合だけ照合する。実行はしないのでクロスビルドでも使える。
- LTO / strip で目印が残ることは未検証。実装 PR の完了条件にする。

**launcher 側も engine が要る。** readiness と停止は bus 経由で、`reiny-cli` の `BusObserver` は zenoh 直書き（`modulecmd/observer.rs:6-60`）。`reiny-launch` の `ModuleObserver` trait（`deployment.rs:37`）が差し替え口。CLI は対応する engine を feature で持ち、`engine` の ID を持っていなければ `plan` でエラーにする。liveliness の無い engine（link）は管理 deployment に使えない。

engine 分割で `ZenohSource` の場所が変わるため、HS（`reiny_rpc.rs`、`hs-gui`）と AP（`adachirei-joint-targets.rs`）は**manifest とは無関係に** reiny を上げる時点で修正が要る。

## 9. 変換例

「後」は v5 案で、実行はできない。

### character-engine: leaf（`crates/99_tsukumoshion/tweet-gen/main.yaml`、13 → 11 行）

```yaml
# before
version: 3
in:
  TimerTick: { type: ctrl.TimerTick, buffer: { latest: 1 } }
  EarthquakeAlert: { type: earthquake.EarthquakeAlert }
  PauseCommand: { type: discord.TsukumoshionPauseCommand }
  TimelineRequest: { kind: rpc, type: twitter.TsukumoshionTimelineRequest, response: twitter.TsukumoshionTimelineResult }
  RecentTextsRequest: { kind: rpc, type: supabase.RecentTextsRequest, response: supabase.RecentTextsResult }
out:
  TweetPosted: { type: twitter.TsukumoshionTweetPosted, qos: command }
  RecordText: { type: supabase.RecordText, qos: command }
run:
  bin: tweet-gen
  provider: tsukumoshion
```

```yaml
# after
version: 5
impl: { bin: tweet-gen }
in:
  TimerTick: { type: ctrl.TimerTick, buffer: { latest: 1 } }
  EarthquakeAlert: earthquake.EarthquakeAlert
  PauseCommand: discord.TsukumoshionPauseCommand
  TimelineRequest: { type: twitter.TsukumoshionTimelineRequest, response: twitter.TsukumoshionTimelineResult }
  RecentTextsRequest: { type: supabase.RecentTextsRequest, response: supabase.RecentTextsResult }
out:
  TweetPosted: { type: twitter.TsukumoshionTweetPosted, qos: command }
  RecordText: { type: supabase.RecordText, qos: command }
```

### character-engine: root（`crates/main.yaml`、67 → 87 行。抜粋）

```yaml
# before
version: 3
deployment: character-engine
providers:
  shared: { type: process, bin_dir: character-engine/target/debug }
  adachirei: { type: process, bin_dir: 00_adachirei/target/debug }
  tsukumoshion: { type: process, bin_dir: 99_tsukumoshion/target/debug }
modules:
  supabase:
    source: character-engine/backbone/supabase
    config: character-engine/config.toml
    in:
      RecordText: { from: [adachirei-tweet-gen.RecordText, tsukumoshion-chat.RecordText, tsukumoshion-tweet-gen.RecordText] }
      ChannelUpsert: { from: [adachirei-discord.ChannelUpsert, tsukumoshion-discord.ChannelUpsert] }
  adachirei-twitter:
    source: 00_adachirei/twitter
    config: 00_adachirei/config.toml
    in:
      TweetPosted: { from: adachirei-tweet-gen.TweetPosted }
```

```yaml
# after
version: 5
deployment: character-engine
engine: zenoh
providers:
  shared: { bin_dir: character-engine/target/debug }
  adachirei: { bin_dir: 00_adachirei/target/debug }
  tsukumoshion: { bin_dir: 99_tsukumoshion/target/debug }
modules:
  supabase:
    source: character-engine/backbone/supabase
    provider: shared
    restart: always
    config: character-engine/config.toml
    in:
      RecordText: [adachirei-tweet-gen.RecordText, tsukumoshion-chat.RecordText, tsukumoshion-tweet-gen.RecordText]
      ChannelUpsert: [adachirei-discord.ChannelUpsert, tsukumoshion-discord.ChannelUpsert]
  adachirei-twitter:
    source: 00_adachirei/twitter
    provider: adachirei
    restart: always
    config: 00_adachirei/config.toml
    in:
      TweetPosted: adachirei-tweet-gen.TweetPosted
```

`docker/stage-runtime.sh` の `target/debug` → `release` 置換はそのまま効く。`check-wiring.sh` は `plan --json` の名前を保てばそのまま通る想定（未実行）。

### AP: `projects/real_test/runtime/hardware/deployment.yaml`（113 → 62 行。抜粋）

文法上の比較だけ。参照先の leaf は現存せず（§3）、実ファイルは書き換えない。

```yaml
# before
version: 3
deployment: hs-projects-real_test
domain: default
providers:
  process:
    type: process
    bin_dir: ../../../../crates/target/debug
modules:
  controller:
    source: ../../../../crates/nodes/hs-controller/profiles/policy-imu-calibration
    in:
      control_mode:
        from:
        - hs-gui.ControlModeCommand
      joint_targets:
        from:
        - hs-gui.JointTargets
```

```yaml
# after
version: 5
deployment: hs-projects-real_test
domain: default
engine: zenoh
providers:
  process:
    bin_dir: ../../../../crates/target/debug
modules:
  controller:
    source: ../../../../crates/nodes/hs-controller/profiles/policy-imu-calibration
    in:
      control_mode: hs-gui.ControlModeCommand
      joint_targets: hs-gui.JointTargets
```

### `examples/component-placement`（3 ファイル 49 → 29 行）

```yaml
# before: examples/component-placement/main.yaml
version: 4
deployment: placement
domain: placement
providers:
  producer:
    type: process
    bin_dir: target/debug
    zenoh_config: sender-zenoh.json
  consumer:
    type: process
    bin_dir: target/debug
    zenoh_config: zenoh.json
component_hosts:
  producer:
    provider: producer
    bin: placement-sender
    on_failure: report
  consumer:
    provider: consumer
    bin: placement-receiver
    on_failure: report
placement:
  placement/sender: producer
  placement/receiver: consumer
modules:
  sender:
    source: sender
    in:
      acknowledgement: {from: receiver.acknowledgement}
  receiver:
    source: receiver
    in:
      data: {from: sender.data}
```

```yaml
# before: examples/component-placement/sender/main.yaml
version: 4
component:
  factory: sender
  factory_revision: "1"
in:
  acknowledgement: {type: placement.Tick, replay: last}
out:
  data: {type: placement.Tick, retention: last}
```

```yaml
# after: main.yaml
version: 5
deployment: placement
engine: zenoh
providers:
  process: {bin_dir: target/debug}
hosts:
  producer: {bin: placement-sender, engine_config: sender-zenoh.json}
  consumer: {bin: placement-receiver, engine_config: zenoh.json}
modules:
  sender:
    source: sender
    host: producer
    in: {acknowledgement: receiver.acknowledgement}
  receiver:
    source: receiver
    host: consumer
    in: {data: sender.data}
```

```yaml
# after: sender/main.yaml（receiver も同様）
version: 5
impl: {component: sender, revision: "1"}
in:
  acknowledgement: {type: placement.Tick, replay: last}
out:
  data: {type: placement.Tick, retention: last}
```

2 つの provider は zenoh 設定だけが違っていたので 1 つになる。`hosts.*.provider` も provider が 1 個なら省略できる。`domain` と `on_failure: report` は既定値。

### profile 間で配線を使い回す

**YAML anchor で足りる。新機能は作らない。** HS の `hs-physics/tests/fixtures/shared/main.yaml` は既に `in: &controller_inputs` / `in: *controller_inputs` を使っている。限界は、同じファイル内だけで、map の一部差し替え（merge key `<<`）はできないこと（コードは `apply_merge` を呼ばない）。CE の 2 キャラクタは配線が違うので使えず、AP の 8 ファイル間の重複も解消しない。ファイルをまたぐ再利用は composite で行う。composite `in` を戻す必要が実際に出たら、そのとき足す。

## 10. 名前の提案

| 名前 | 理由 | 代案 |
| --- | --- | --- |
| `impl` | 決定事項 2 | `implementation` |
| `impl.bin` / `impl.component` | 決定事項 2。Cargo と現行の語 | — |
| `impl.revision` | `impl.component` の下なので `factory_` は不要 | `factory_revision` のまま |
| `impl.companions` / `impl.owned_children` | 公開済みの名前を変えない | `helpers` / `children` |
| `engine` | crate 名 `reiny-engine` と同じ語 | `transport`（component の別概念と衝突） |
| `engine_config` | 今の `zenoh_config` の engine 中立版 | `engine_settings` |
| `providers.*.cargo` / `.profile` | 出所が Cargo のビルドであること。`bin_dir` と対 | `build: {profile}`（消した `build` と紛らわしい） |
| `hosts` / `modules.*.host` | 短く、call から参照する形に合う | `component_hosts` のまま |
| `[package.metadata.reiny] leaves` | 並べるのは leaf | `ports`、`manifests` |
| `ports::<impl>::{input,output}` | YAML の `in` は Rust の予約語 | `inputs` / `outputs` |
| `reiny::PortHost` | ポートを開ける側 | `Ports`（内部型と衝突） |
| `--engine` / `--engine-config` | manifest のキーと同じ語 | `--reiny-engine…` |
| `reiny generate ports` | 何を作るかが分かる | `reiny ports` |

`restart` / `on_failure` / `kind` / `provider` / `config` / `source` は現行名のまま。

## 11. 未決事項（推奨つき）

1. **Git source を落とすか。** 推奨: 落とす（`lock.yaml` と `reiny update` も消える）。残すなら `source: {git, rev, path}` をそのまま持ち込め、文法は増えない。
2. **AP の参照切れ deployment.yaml。** 推奨: 触らない。実行する予定があるなら v3 の時点で直す必要がある。
3. **`engine` は必須でよいか。** 推奨: 必須。省略して「バイナリの目印が揃っていればよい」とする案は 1 行減るが、root を読んでも engine が分からない。
4. **provider が 1 個のときの `provider` 省略。** 推奨: 許す（CE のように複数なら必須）。
5. **leaf の既定 `config` をなくしてよいか。** 推奨: なくす。HS の 4 本は root へ移す。
6. **`schema.yaml` の型の重複（妥協 1）。** 推奨: v5 の後に、leaf から `services` と `projects.<pkg>.types` を導く設計を別に起こす。
7. **RPC を `response` の有無で表すこと。** 推奨: そうする。明示を優先するなら `kind: rpc` を残す（その場合 root の `kind` と同名が 2 つになる）。

## 12. 移行と周辺への影響

**読むのは 5 だけ。** このリポジトリの方針（旧名の alias を置かない、CHANGELOG 0.11.0 / 未リリース）に合わせる。3/4 の並行読み込みは、利用者が少ないので持たない。

**恒久的な変換コマンドは作らない。** 対象は CE 12、HS 14、examples 38。`build` → `cargo` provider と設定の移動は判断が要る。examples は使い捨てスクリプト + 目視で直す（本書の変換例の下書きもそうした）。CE は `=0.11.0` 固定なので好きな時点で上げられる。

| 対象 | 影響 |
| --- | --- |
| `MODULE_MANIFEST_VERSION`（`reiny-core/src/bindings.rs:16`） | 3 → 5（4 は `reiny-launch` 内の直書き） |
| module bindings / report（version 3） | **変えない**（HS/AP が手組み） |
| `plan --json` | node の `run.*` / `provider.type` / `bin_dir` / `bindings` / `connections` の名前を保つ。`provider.zenoh_config` / `connect` は消え、node に `engine_config` が増える |
| `lock.yaml` | Git source を落とすなら廃止。残すなら不変 |
| `prepare` / prepared file | 保存する型が変わるので `PREPARED_FILE_VERSION` 2 → 3。fingerprint に engine の ID と設定内容を含める |
| `bundle` | `manifest.build = None`（`bundle/manifest.rs:19`）の代わりに `cargo` provider を `bin_dir` に書き換える。`engine_config` を再配置 |
| frozen bindings（手組み含む） | 不変 |
| `reiny new` / `init` / `check` | 雛形と検査を v5 に |
| `docs/modules.md`, `docs/main.schema.yaml`, CHANGELOG | 書き直し |

## 13. 実装の分割

前提: `refactor/engine-crates` が先にマージされる。PR 4 まで揃うまでタグを打たない。

| # | PR | 完了条件 / テスト |
| --- | --- | --- |
| 1 | reiny-build: v5 leaf の読み込みと型付きポート生成、`PortHost` | 生成物がコンパイルできる。RPC の response 不一致・名前衝突・未知の型がエラー。複数 bin の package。既存 API 不変 |
| 2 | engine の目印、`declare_engine!`、`--engine` / `--engine-config` | release + LTO + strip で目印が読める（Linux / Windows）。不一致の子が engine を開かずに終了。owned child へ伝わる |
| 3 | reiny-launch: bin → package の解決（未接続の内部関数） | 同名 bin を持つ 2 workspace を leaf の位置で区別。0 個 / 複数はエラー。`bin_dir` では Cargo を呼ばない |
| 4 | **切り替え**: v5 parser、3/4 削除、launcher / prepare / bundle / CLI、examples 全部、文書 | 全 examples の CI が通る。`version: 3` と旧形式が拒否される。bindings が変換前と同一（golden 比較）。目印不一致で spawn が 0 回。`plan` が Cargo を呼ばない |
| 5 | 削除の後始末: `BuildSpec::Command`、resources、Git 取得（§11-1 次第） | ビルドと CHANGELOG |
| 6 | `reiny generate ports --lang python` | 生成した関数で UniFFI の送受信テスト |
| 7 | 利用者の更新: CE、HS | CE: `check-wiring.sh` が無変更の jq で通る。HS: fixture と `check_layout.py` |

## 14. リスク

- **PR 4 が大きい。** 分けると 3/4 と 5 の並行読み込みが要る。PR 1〜3 を先に出して小さくする。
- **目印の走査が最適化で壊れる。** 「目印なし」は起動拒否なので安全側だが、全部起動できなくなる。PR 2 で先に確かめる。
- **生成は 1 bin につき 1 leaf。** variant がずれても、ビルドではなく `ready()` まで分からない。
- **engine 分割の API が未確定。** `#[reiny::main(engine = …)]` と engine 設定の読み込み口が変われば §7 / §8 を直す。
- **削除したキーを使う未調査の利用者。** 調査したのは §3 の範囲だけ。
