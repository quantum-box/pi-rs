# pi-rs

[English](README.md) | 日本語

pi-rs は、組み込み可能な Rust 製のエージェントループです。モデル応答のストリーミング、
ツール、追記専用のセッションジャーナル、Rust のネイティブ拡張に対応します。
ワークベンチは対話型ターミナル、テキストと JSON の出力モード、JSONL の制御インターフェースを提供します。

Rust アプリへの組み込みについては、Tauri ホストの例とブラウザー上の WASM の現時点での制約を
まとめた [SDK 組み込みガイド](docs/sdk-embedding.md)を参照してください。

ローカルの Ollama サーバーを使ってネイティブ SDK のセッションを試すには、次のコマンドを実行します。

```sh
ollama pull qwen2.5:7b
cargo run --locked -p pi-rs-ollama --example sdk_chat
```

インストール済みの別のモデルを選ぶには、`PI_RS_EXAMPLE_MODEL` を設定します。

## インストール

[rustup](https://rustup.rs/) で Rust 1.89 以降をインストールし、次のコマンドを実行します。
Cargo が `pi` をソースからビルドするため、数分かかることがあります。

```sh
cargo install --locked --git https://github.com/quantum-box/pi-rs.git pi-rs-coding-agent --bin pi
pi --version
```

開発版の `pi --version` には、`pi-rs 0.1.1+dev.5836e04233f8` のように
ビルドしたコミットの先頭12桁が付きます。バージョンに対応する `vX.Y.Z` タグから
ビルドすると、バージョン番号だけが表示されます。変更 PR にバージョン更新を含めて
マージ後にタグを打つ方法は[リリース手順](docs/releasing.md) を参照してください。

シェルで `pi` が見つからない場合は、Cargo の実行ファイル用ディレクトリを `PATH` に追加します。
既定の場所は macOS と Linux では `~/.cargo/bin`、Windows では
`%USERPROFILE%\.cargo\bin` です。

クローン済みのリポジトリからインストールする場合は、そのルートディレクトリで実行します。

```sh
cargo install --locked --path crates/coding-agent --bin pi
```

## 対話型ターミナル

作業対象のプロジェクトのディレクトリで `pi` を起動します。ローカルモデルを使う場合は
Ollama を起動し、次のコマンドを実行します。

```sh
ollama pull qwen2.5:7b
pi --provider ollama --model qwen2.5:7b
```

セッションは作業ディレクトリごとに `~/.pi-rs/sessions/` に保存されます。
`PI_RS_HOME` で保存先のルートを変更できます。`pi --continue` で現在の作業ディレクトリの
最新セッションを再開し、`pi --session <path>` でパスを指定してセッションを開きます。

Enter でプロンプトを送信し、Shift+Enter で改行します。Alt+Enter は追加の指示をキューに入れ、
Escape は処理中の操作をキャンセルします。PageUp と PageDown で会話履歴をスクロールできます。
待機中はステータスバーがアニメーションし、経過時間、ローカルの Ollama が報告したモデルの
読み込み状況、モデルの思考や回答生成の進行状況を表示します。トークンの合計は確定済みの
使用量として表示し、処理が完了すると更新します。
`/help` で `/model`、`/new`、`/resume`、`/compact`、`/tree`、`/checkout`、
`/plan`、`/review`、`/notes`、`/todo` などのコマンドを確認できます。
CLI と対話モードでは、既定で `read`、`write`、`edit`、`bash`（Windows では
`powershell`）が有効です。シェルコマンドは `pi` を起動したユーザーの権限で実行されます。
`--coding-tools` を指定すると、`grep`、`find`、`ls` も有効になります。

```sh
pi --print 'Explain this project'
pi --mode json 'Explain this project'
pi --mode rpc
```

従来の `pi-rs ... run <prompt>` は引き続き JSONL を出力します。
`--tools read,grep` で使用できるツールを指定し、`--tools=+grep,-bash` で既定のツール構成を
調整できます。`--exclude-tools "mcp__*"` はパターンに一致するツールを除外し、`--no-tools` は
すべてのツールを無効にします。`--no-builtin-tools` を指定した場合は、拡張ツールを引き続き使用できます。
利用できる RPC コマンドは [互換性チェックリスト](docs/native-parity.md)に記載しています。

モデルとの HTTP 接続は、既定で通信が途絶えてから 5 分でタイムアウトし、データを受信するたびに
計測をリセットします。設定を変更するには、`/settings` を開くか、`settings.json` の
`httpIdleTimeoutMs` にミリ秒数または `"disabled"` を指定します。
`{"httpIdleTimeoutMs":"disabled"}` を設定すると、HTTP のアイドルタイムアウトが無効になります。
`--model-timeout-secs` では処理全体の制限時間を別途設定できます。
Bedrock Runtime は、比較対象として固定している Pi アダプターと同様に、AWS SDK のタイムアウトを
使用します。Bedrock Runtime と認証情報プロバイダーへのリクエストには、ワークベンチの HTTP
プロキシ設定、プロキシ用の環境変数、`no_proxy` による除外が適用されます。
AWS インスタンスとコンテナのメタデータエンドポイントには直接接続します。

OpenAI の API キーと API 課金を使う場合は、`OPENAI_API_KEY` を設定し、
`pi --provider openai --model gpt-4.1` のように `openai` プロバイダーを指定します。

対象の ChatGPT プランに含まれる利用枠を使う場合は、ChatGPT アカウントでログインし、
ブラウザーでプランの利用を許可します。

```sh
pi login openai-chatgpt
pi --provider openai-chatgpt
```

対話型ターミナルでは `/login openai-chatgpt` で同じログイン手順を開始し、
`/logout openai-chatgpt` でログアウトできます。利用可能なモデルと利用枠は、
アカウントとワークスペースによって異なります。アプリの利用状況は
[ChatGPT の設定](https://chatgpt.com/settings/usage)で管理できます。
`pi login openai-chatgpt --new-account` で別のアカウントやワークスペースを追加し、
`pi login openai-chatgpt --list-accounts` で一覧を表示し、
`pi login openai-chatgpt --account <client-id>` で使用する登録先を選択できます。
対話型ターミナルの `/login` メニューからも、保存済みアカウントの選択や新規追加ができます。

Amazon Bedrock を使うには、対話型ターミナルで `/login amazon-bedrock` を実行し、
Bearer トークン、名前付き AWS プロファイル、既存の AWS 認証情報チェーンのいずれかを選びます。
選択内容は Pi の `auth.json` に保存され、`/logout amazon-bedrock` で削除できます。
名前付きプロファイルは AWS SDK が解決し、プロセスの環境変数はそのままです。
pi-rs では、プロファイルや認証情報チェーンを明示的に選ぶと、その選択が環境変数
`AWS_BEARER_TOKEN_BEDROCK` より優先されます。比較対象の Pi v1.5 では常にこの
環境変数が優先されます。認証方法を明示していない場合は、pi-rs でもこの環境変数が優先されます。

Kimi Code のサブスクリプションを使うには、`pi login kimi-coding` を実行してデバイス認証を
完了し、`--provider kimi-coding` を指定します。対話型ターミナルでは `/login kimi-coding` と
`/logout kimi-coding` でログインとログアウトができます。トークンは `auth.json` を通じて
Pi と共有され、自動で更新されます。API キーを使う場合は `/login kimi-coding api-key` を
実行するか、`KIMI_API_KEY` を設定します。

## 外部アプリから使う（ACP）

`pi --mode acp` は標準入出力で [Agent Client Protocol](https://agentclientprotocol.com)
（バージョン1）を話します。ACPクライアントからセッション開始、プロンプト送信、
返答とツール実行の逐次表示、ツールの許可、キャンセルができます。これは pi-rs の
拡張で、本家 Pi にACPモードはありません。

[T3 Code](https://github.com/pingdotgg/t3code) で使う場合は、プロバイダーを追加して
**ACP** → **Local ACP command** を選びます。

| 項目 | 値 |
| --- | --- |
| Executable | `which pi` で表示される絶対パス |
| Arguments（1行に1つ） | `--mode` と `acp` |

pi-rs を実行するのはスマホではなく T3 Code サーバーのあるコンピューターです。
先にそのコンピューターでログインと既定モデルの設定を済ませてください。モデルと
thinking レベルはクライアントから変更できます。`--provider` などの他のオプションは
引数の行を追加して指定します。

`read`、`grep`、`find`、`ls` 以外のツールはクライアントに許可を求めます。
T3 Code は既定の full-access モードでは自動で許可します。毎回確認したい場合は
**Supervised** を選んでください。対応範囲は [ACPモード](docs/acp.md) を参照してください。

## ネイティブ拡張

対話型ターミナルでは、メモ、TODO チェックリスト、計画モード、ブランチレビューを利用できます。
各機能の状態はセッションジャーナルに保存され、セッションの分岐に引き継がれます。

```text
/notes Keep the public API compatible
/todo [{"text":"Inspect the parser","status":"in_progress"}]
/plan Investigate before making changes
/plan accept
/review Check the parser changes
```

単発の実行で同梱の拡張を使う場合は、拡張を明示的に有効にします。

```sh
pi --session /tmp/example-session.jsonl --extension notes \
  extension notes set 'Keep the public API compatible'
```

Google AI Pro / Ultra などの Google アカウント契約で Gemini を使う場合は、公式の
Google Antigravity CLI（`agy`）をインストールしてログインすると、`agy` プロバイダー（pi-rs 独自拡張）が自動で有効になり、他のプロバイダーと同じように `/model` や `--provider agy` からそのまま使えます。

```sh
curl -fsSL https://antigravity.google/cli/install.sh | bash
agy login
pi --provider agy --model gemini-4-neon-high
```

別モデルを使っているセッションからサブエージェント的に `agy` を呼び出したい場合は、`--extension agy`（または `settings.json` の `extensions` に `"agy"`）で `/agy` コマンドと `agy` ツールも併用できます。

拡張の一覧、設定方法、拡張の作成と登録に使う Rust API は
[ネイティブ拡張ガイド](docs/native-extensions.md)を参照してください。
Pi v1.5.0 との互換性について、実装済みの機能と今後の対応予定は
[互換性チェックリスト](docs/native-parity.md)で確認できます。

## ローカルで実行

Rust 1.89 以降、Ollama、ツール呼び出しに対応したローカルモデルが必要です。
macOS と Linux では、ワークベンチの固定コマンド実行ツールが `/usr/bin/wc` を使います。

```sh
ollama pull qwen2.5:7b
cargo build --locked --release -p pi-rs-coding-agent

state="$(mktemp -d)"
workspace="$(mktemp -d)"
printf 'XR-314\n' > "$workspace/stock.txt"
target/release/pi-rs --session "$state/session.jsonl" --workspace "$workspace" \
  --model qwen2.5:7b run 'Use read_text on stock.txt and give me the code.'
```

セッションは、ツールに公開するワークスペースの外に保存します。セッションを開き直すときは、
モデル、ワークスペース、拡張のオプションを再指定してください。
`inspect` はジャーナルのレコード ID とツールの状態を表示します。
`checkout <record-id>` は確定済みの分岐点を選びます。
`compact --keep-turns 1` はツールを使わずに要約を生成し、最新のターンを保持します。
独自の要約を使うには `--summary <text>` を指定します。その後の `run` には圧縮された
コンテキストが渡されます。`resume` は未完了のターンを続行し、完了済みであれば保存済みの
回答を返します。

- `--project .` は信頼済みの `AGENTS.md` ファイルを読み込みます。ワークスペースからの相対パスで
  サブディレクトリを指定すると、配下の指示も読み込めます。
  `--skill harness-extension` は対応する `.pi/skills/<name>/SKILL.md` を明示的に読み込みます。
- `read_text` はサイズ制限の範囲内で UTF-8 ファイルを読み込みます。`count_lines` は環境変数を
  空にした状態で固定コマンドを実行します。実行には `--allow-commands` が必要です。
  `--orders <collection-url>` は、読み取り専用の `GET <collection-url>/<id>` を使う
  `lookup_order` を追加します。認証には `PI_RS_MODEL_TOKEN` または `PI_RS_ORDERS_TOKEN` を
  別途設定します。
- `run` または `resume` に `--stdin-control` を指定すると、
  `{"type":"steer","content":"..."}`、`{"type":"followup","content":"..."}`、
  `{"type":"cancel"}` を 1 行 1 JSON として受け付けます。初回と再送で同じ UUID を `id` に
  指定すると、重複を防げます。`input_queued` イベントは入力が永続化されたことを通知します。途中の指示
  （`steer`）は次のモデル呼び出し前に反映され、追加の指示（`followup`）は現在のターンが
  終わってから処理されます。Ctrl+C でもキャンセルできます。
- 標準出力は JSONL 形式です。既定ではレコード ID、状態、ツール名、使用量、最終回答を出力します。
  信頼できるワークスペースで `--trace` を指定すると、リクエストのコンテキスト、ツールの引数と出力、
  ストリーミング中のテキストも含まれます。ジャーナルには会話データが含まれ、Unix ではモード
  `0600` で作成されます。ジャーナルとトレース出力は非公開の場所に保存してください。

クラッシュ、キャンセル、タイムアウトの前に実行を開始した操作は、結果が不明な場合があります。
`inspect` で操作 ID を調べ、操作先のサービスで結果を確認してから、
`reconcile <operation-id> <succeeded|failed> <evidence>` と `resume` を実行します。
代わりに新しいプロンプトを送ると、upstream の pi と同じく、中断した呼び出しを失敗
（途中まで実行された可能性あり）として記録し、再実行せずに会話を続けます。
操作を実行するかどうかはホストが決め、分岐するには履歴の確定が必要です。
ライフサイクルと保存の詳細は [実行と拡張の契約](docs/extensions.md)を参照してください。

## 開発と評価

```sh
cargo test --locked --workspace
cargo clippy --locked --workspace --all-targets -- -D warnings
```

[coding-agent クレート](crates/coding-agent/src/lib.rs)は、ツール登録、コマンド実行ポリシー、
バージョン付きのコンテキスト拡張を提供します。
比較対象の Pi のバージョンと、AIP、Field、Workspace Runtime との責務の境界は
[評価と採用](docs/evaluation.md)に記録しています。

### 実行仕様

- `--context-window <estimated-tokens>` は、1 回の実行につき最大 1 回の自動圧縮を有効にします。
  最新のリクエストは原文のまま保持し、古い履歴は同じ出力上限内で要約します。
- `--run-id <uuid>` を指定すると、ホストは初回のリクエストと明示的な `resume` を
  対応付けられます。初回リクエストが重複した場合は、モデルやツールを呼び出す前にエラーになります。
- 標準出力は JSONL 形式です。エラーは標準エラー出力に書き込みます。終了コードは成功が 0、
  実行時エラー（結果の確定を待つ操作を含む）が 1、CLI の入力エラーが 2、キャンセルが 130 です。
  出力パイプが切断されてもジャーナルへの永続化は継続します。最終状態はジャーナルで確認してください。
- プロバイダーに依存しない組み込み、計画モード、ブランチレビューについては
  [アーキテクチャ](docs/architecture.md)と [拡張の契約](docs/extensions.md)を参照してください。

合成課題でのコード修正、書き込み、圧縮、ブランチレビューの評価については
[Pi との詳細比較](docs/expanded-evaluation.md)を参照してください。
