# Nix / NixOS でのビルドとサービス運用

`flake.nix` は devShell に加えて、次の出力を提供する。

- `packages.<system>.systemw` — `systemw` CLI と `systemwd` を含むパッケージ
- `packages.<system>.systemwd` — `systemwd` のみを公開するパッケージ
- `nixosModules.default` / `nixosModules.systemw` — `services.systemw` モジュール
- `homeModules.default` / `homeModules.systemw` — Home Manager 用の `services.systemw` モジュール

## パッケージをビルドする

```sh
nix build .#systemwd
nix build .#systemw
./result/bin/systemwd --help
```

Rust ツールチェーンは fenix の stable を使い、`Cargo.lock` の内容で固定する。
Harmion の git 依存は `flake.nix` の `harmionOutputHashes` に固定ハッシュを持つ。
Harmion の rev を更新したら `Cargo.lock` とこのハッシュも更新すること。

## NixOS サービスとして動かす

```nix
{
  inputs.systemw.url = "path:/path/to/systemw";

  nixosConfigurations.myhost = nixpkgs.lib.nixosSystem {
    modules = [
      systemw.nixosModules.default
      {
        services.systemw = {
          enable = true;
          nodeId = "my-node";
          # 既定は /var/lib/systemw と /run/systemw/control.sock
          surfaceAddr = "127.0.0.1:47821";
          environment.RUST_LOG = "info";

          # 単一ノードで cluster を始める場合
          cluster.enable = true;
          cluster.bootstrap = true;
        };
      }
    ];
  };
}
```

主なオプションは次のとおり。

| オプション | 既定値 | 説明 |
| --- | --- | --- |
| `enable` | `false` | `systemwd` を systemd サービスとして起動する |
| `package` | flake の `systemwd` | 実行するパッケージ |
| `user` / `group` | `systemw` | サービスの実行ユーザー・グループ |
| `dataDir` | `/var/lib/systemw` | SQLite store・ノード状態・cluster 状態の置き場 |
| `nodeId` | `networking.hostName` | ノード ID |
| `controlSocket` | `/run/systemw/control.sock` | 管理 API の Unix socket |
| `surfaceAddr` | `127.0.0.1:47821` | Surface HTTP の loopback アドレス |
| `environment` | `{}` | 追加の環境変数（例: `RUST_LOG`） |
| `environmentFile` | `null` | systemd の `EnvironmentFile` |
| `extraArgs` | `[]` | `systemwd` に追加する引数 |
| `cluster.enable` | `false` | cluster control plane を有効にする |
| `cluster.bootstrap` | `false` | 単一ノード cluster を bootstrap / resume する |
| `cluster.join` | `null` | 指定した leader に join する |
| `cluster.peers` | `[]` | 静的 peer（`<node-id>=<endpoint-id>[@addr1,addr2]`） |
| `cluster.listen` | `0.0.0.0:0` | cluster の Iroh listen アドレス |
| `cluster.n0` | `false` | n0 の relay/discovery を使う |

`cluster.enable = true` のときは `bootstrap` / `join` / `peers` のいずれかが必要。

### CLI から接続するときの注意

`systemwd` は管理 socket の接続元 UID がデーモンと同じであることを要求する。
そのため CLI もサービスと同じユーザーで実行し、socket パスを環境変数で指定する。

```sh
sudo -u systemw env \
  SYSTEMW_CONTROL_SOCKET=/run/systemw/control.sock \
  /run/current-system/sw/bin/systemw cluster status
```

（`sudo -u systemw` が利用できない環境では `su -s /bin/sh systemw -c ...` などを使う。）

### cluster の secret key

`systemwd` の `--cluster-secret-key` はコマンドライン引数として渡すため、
プロセス一覧に現れる。サービスから渡す場合は `extraArgs` に追加できるが、
秘密情報の扱いには注意すること。将来 `SYSTEMW_CLUSTER_SECRET_KEY` などの
環境変数・credential 経由に対応する余地を残している。

## Home Manager モジュールとして動かす

`systemw` は個人のユーザーが操作するローカルデーモンであり、管理 socket も
「同じ UID からの接続のみ」を受け付ける。そのため、常時ログインしている個人環境では
Home Manager のユーザーサービスとして動かすほうが自然なことが多い。

```nix
{
  imports = [ inputs.systemw.homeModules.default ];

  services.systemw = {
    enable = true;
    environment.RUST_LOG = "info";

    # 単一ノードで cluster を始める場合
    cluster.enable = true;
    cluster.bootstrap = true;
  };
}
```

Home Manager 版の既定値は NixOS 版と少し異なる。

- `dataDir` は `$XDG_STATE_HOME/systemw`（既定では `~/.local/state/systemw`）
- `controlSocket` は `null` で、`systemwd` と CLI の既定どおり
  `$XDG_RUNTIME_DIR/systemw/control.sock` を使う
- `nodeId` は `home.username`
- `package` は CLI とデーモンを含む `packages.<system>.systemw`
- `installPackage = true` により `home.packages` に自動で追加される

CLI は同じユーザーでそのまま実行できる。

```sh
systemw cluster status
```

`controlSocket` を明示的に変更した場合は、CLI 用に
`SYSTEMW_CONTROL_SOCKET` が `home.sessionVariables` に自動設定される。

注意点:

- systemd user service は通常ログアウト時に停止する。ノードをログイン状態に依存せず
  常時動かしたい場合は、NixOS モジュール（システムサービス）か、
  `users.users.<name>.linger = true` を併用する。
- 複数ユーザーで 1 台のマシンを共有し、システム全体のサービスとして動かしたい場合は
  NixOS モジュールのほうが適している。

## 注意点

- `systemwd` は Wasmtime の JIT を使うため、サービスには
  `MemoryDenyWriteExecute` を設定していない。
- `ProtectSystem = "strict"` を使うため、`dataDir` を `/var/lib` 以外にする場合は
  あらかじめディレクトリを作成し、`user` が書き込めるようにしておくこと。
- `android` devShell は重く、CI では未検証。
