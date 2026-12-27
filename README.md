# Threads マルチアカウント自動投稿アプリ

複数の Threads アカウントへの投稿を、予約・繰り返し・分析までまとめて回すための Web アプリです。Rust（Axum）＋ SQLite の単一バイナリで動作し、VPS 上に Docker Compose で常駐させる構成を想定しています。

Threads 公式 API（OAuth）でアカウントを連携し、投稿の下書き・予約・定期投稿のストック管理、公開後の Insights 収集までを 1 つの管理画面で行います。アクセストークンは暗号化して保存され、期限が近づくと自動で更新します。AI クライアントから操作できる MCP サーバーも内蔵しています。

## できること

- **アカウント連携**：Threads 公式 API の OAuth で複数アカウントを連携。トークンは AES-256-GCM で暗号化保存し、失効前に自動更新。付与スコープの不足は画面で表示
- **投稿**：テキスト／画像／動画、ツリー（連投）、カルーセル（最大20件）に対応。動画は ffprobe で形式・コーデック・長さを検証してから受け付け
- **予約投稿**：日時を指定して予約。公開処理は冪等で、応答不明のまま滞留した投稿を自動で復旧確認し、二重公開を防ぐ
- **繰り返し投稿**：cron 式のスケジュールと投稿ストック（在庫）で定期投稿を生成。ストック切れや失敗は通知して止まる
- **分析**：投稿別・日次の Insights を自動収集し、エンゲージメント率やフォロワー数の推移を表示
- **MCP 連携**：Streamable HTTP の MCP サーバーを内蔵し、下書き作成・予約・分析取得などのツールを AI クライアントから操作可能（即時公開は既定で無効）
- **通知**：投稿失敗やトークン失効などを Discord / Slack の Webhook へ通知（抑制ルールつき）
- **バックアップ**：SQLite スナップショットとメディアのアーカイブを同じ時刻印で作成し、7世代保持。リストア用スクリプト同梱
- **認証**：シングルオーナー専用。Argon2id のパスワードハッシュ、署名付きセッション、CSRF 対策、ログインのレート制限

## 動作環境

- Docker Engine と Docker Compose plugin（推奨構成）
- 動画を使う場合は ffprobe（Docker イメージには固定バージョンを同梱）
- Threads API の利用には Meta Developer App と、各プロフィールの Threads Tester 登録が必要です

> Meta アプリは開発モードのまま運用する前提です。対象プロフィールを Threads Tester に登録し、各プロフィール側で招待を承認すれば、App Review なしで自分のアカウントに対して全スコープが使えます。

## VPS の初回設定

1. Docker Engine と Docker Compose plugin を用意し、このリポジトリを VPS に配置します。
2. `.env.example` を `.env` にコピーし、全ての `REPLACE_...` 値を実値に置き換えます。`.env` は Git に追加しないでください。
3. Meta Developer Dashboard で Threads API を有効にし、対象プロフィールを Threads Tester に登録して招待を承認します。OAuth redirect URI は `https://<ドメイン>/oauth/callback` です。必要なスコープは `threads_basic`、`threads_content_publish`、`threads_manage_insights`、`threads_read_replies`、`threads_manage_replies` です。
4. `.env` の `PUBLIC_BASE_URL` と `SITE_ADDRESS` に同じ HTTPS ドメインを設定し、`THREADS_APP_ID` と `THREADS_APP_SECRET` を入力します。
5. オーナーの Argon2id パスワードハッシュを作ります。プロンプトへ入力した値は画面に表示されず、出力された PHC 文字列だけを `.env` の `ADMIN_PASSWORD_HASH` へ保存します。

   ```sh
   docker compose run --rm app hash-password
   ```

   暗号鍵とセッション/MCP鍵はそれぞれ独立した値を生成してください。

   ```sh
   openssl rand -base64 32  # APP_ENCRYPTION_KEY
   openssl rand -hex 32     # SESSION_SECRET
   openssl rand -hex 32     # MCP_API_KEY
   ```

6. 起動します。Caddy が HTTPS を終端し、アプリの 8080 ポートはホストへ公開しません。

   ```sh
   docker compose up -d --build
   docker compose ps
   curl -fsS https://<ドメイン>/healthz
   ```

   初回起動時に SQLite migration が適用されます。Rust toolchain は `rust-toolchain.toml` で固定し、コンテナ内 ffprobe のバージョンも Docker イメージで固定しています。

`ALLOW_DEMO_SEED=true` を明示した環境でのみ `docker compose run --rm app seed-demo` が使えます。デモアカウントは合成データで status が `revoked` になり、実投稿には使えません。運用環境では `ALLOW_DEMO_SEED=false` にしてください。

## MCP 接続

Streamable HTTP endpoint は `https://<ドメイン>/mcp` です。クライアントの remote MCP 設定に、endpoint と Bearer トークンを登録します。

```json
{
  "mcpServers": {
    "threads-manager": {
      "url": "https://threads.example.com/mcp",
      "headers": {
        "Authorization": "Bearer <MCP_API_KEY>"
      }
    }
  }
}
```

`MCP_ALLOW_IMMEDIATE_PUBLISH=false` が既定値です。許可する場合は `.env` で `true` に設定し、コンテナを再起動してください。`create_post` の素材指定にはアプリ内の `media_asset_ids` を使います。外部 URL の素材は受け付けません。

## バックアップとリストア

`backup` は SQLite の `VACUUM INTO` スナップショットとメディア tar.gz を同じ UTC stamp で作成し、7世代を保持します。Compose の `backup-data` volume に保存されます。ホスト cron から毎日実行します（下の例は UTC 05:00）。

```cron
0 5 * * * cd /path/to/threads-multi-account-manager && docker compose run --rm backup
```

バックアップ stamp は `YYYYMMDDTHHMMSSZ` 形式です。復元時はアプリを停止し、両方の成果物を戻してから起動します。復元スクリプトは現在の `/data/threads.db` と `/media` を置き換えます。

```sh
docker compose run --rm backup
docker compose run --rm --entrypoint sh app -c 'ls -1 /backups'
scripts/restore.sh 20261210T050000Z
docker compose ps
```

名前付き volume をホストへ直接エクスポートする場合は、停止中の補助コンテナを使って `/backups` をコピーしてください。バックアップは VPS 内の別 volume なので、VPS 障害に備えて定期的に別ホストにも転送します。転送先や暗号化/保持期間は運用環境で決めてください。

## ブラウザ操作マニュアルの生成

`manual/` の Playwright スクリプトはログイン後、主要な管理画面を開いてスクリーンショット付き Markdown を `manual-output/` に生成します。認証情報は環境変数から読み、出力先は Git 管理対象外です。

```sh
read -rsp 'Owner password: ' MANUAL_ADMIN_PASSWORD; echo
export MANUAL_ADMIN_PASSWORD
cd manual
npm install
npx playwright install chromium
MANUAL_BASE_URL=https://threads.example.com \
MANUAL_ADMIN_USERNAME=owner \
npm run generate
unset MANUAL_ADMIN_PASSWORD
```

## 開発用コマンド

```sh
cargo build
cargo test
cargo clippy --all-targets -- -D warnings
cargo fmt -- --check
```

## 環境変数

主なものは次のとおりです。全項目は `.env.example` を参照してください。

| 変数 | 内容 |
|---|---|
| `SITE_ADDRESS` / `PUBLIC_BASE_URL` | 公開ドメイン（Caddy とアプリで同じ値を使う） |
| `DATABASE_URL` | SQLite の接続先 |
| `APP_ENCRYPTION_KEY` | トークン暗号化鍵（Base64 の32バイト） |
| `ADMIN_USERNAME` / `ADMIN_PASSWORD_HASH` | オーナーのログイン名と Argon2id ハッシュ |
| `SESSION_SECRET` | セッション署名鍵 |
| `THREADS_APP_ID` / `THREADS_APP_SECRET` | Meta アプリの資格情報 |
| `MCP_API_KEY` | MCP エンドポイントの Bearer トークン |
| `MCP_ALLOW_IMMEDIATE_PUBLISH` | MCP からの即時公開を許可するか（既定 `false`） |
| `DISCORD_WEBHOOK_URL` / `SLACK_WEBHOOK_URL` | 通知先（任意） |
| `MEDIA_VIDEO_MAX_MB` | 動画の受付上限（既定 200） |

## ライセンス

MIT License（[LICENSE](LICENSE)）

## 問い合わせ

X の DM（[@switch_mk](https://x.com/switch_mk)）へお願いします。
