# Secret Vault Hook

这个官方外置 Hook 将当前 Profile 的 Vault 密钥注入获准运行的环境变量。提示词中使用 `{{agentd:secret:<alias>}}`，事件流和 SQLite 中的密钥回显会替换为同一占位符。

## 构建和安装

在仓库根目录执行。将 `trusted_sha256` 设为已核准的插件二进制摘要。

```sh
make build
bin/agentd --profile personal plugin install bin/agentd-hook-secret-vault --sha256 "$trusted_sha256"
bin/agentd --profile personal plugin options set agentd-hook-secret-vault profile=personal
```

将 `agentd-hook-secret-vault: "<已核准的 SHA-256>"` 添加到 Profile 配置的 `plugin_sha256_allowlist`，保留已有条目。运行 `agentd --profile personal plugin verify` 核对摘要和允许列表，然后启用插件。

```sh
bin/agentd --profile personal plugin enable agentd-hook-secret-vault
```

如果刚修改了正在运行的守护进程的允许列表，排空后重启守护进程以加载新配置。允许列表已生效时，执行 `agentd --profile personal plugin reload agentd-hook-secret-vault` 应用启用状态和选项变更。

## 配置

通过 `agentd --profile personal plugin options set agentd-hook-secret-vault <key>=<value>` 写入选项。用 `plugin options list agentd-hook-secret-vault` 查看当前设置。

| 选项 | 默认值 | 用途 |
| --- | --- | --- |
| `profile` | `default` | Vault 所属 Profile。使用其他 Profile 时显式设置。 |
| `data_dir` | 空 | 覆盖 Vault 的 Profile 数据目录。默认使用 `~/.agentd/profiles/<profile>`。 |
| `strict_mode` | `true` | 拒绝缺失、未授权的显式引用，及中途引用尚未注入的密钥。设为 `false` 时跳过这些引用。 |
| `rewrite_prompt_mode` | `annotate_env` | 为启动提示词与后续输入中的占位符标注环境变量。使用 `keep_placeholder` 可保留原样。 |
| `auto_inject_tags` | 空 | 逗号分隔的标签。自动注入匹配任一标签且获当前运行时授权的密钥。 |
| `magpie_export_path` | 空 | 可选的 Magpie 占位符目录文件。获准启动时尽力刷新，导出别名、占位符和授权元数据。 |

## 使用密钥

在带有 `agentd secret` 命令的版本中，通过标准输入或文件将密钥存入相同 Profile，并按需限制其允许的运行时。启动时可以在提示词中使用占位符，或用 `--secret` 显式注入别名。

```sh
agentd --profile personal secret set github_token --value-file "$token_file"
agentd --profile personal run --runtime "$runtime_id" '用 {{agentd:secret:github_token}} 查询仓库'
agentd --profile personal watch --reveal-secrets "$run_id"
```

后续 `steer` 可继续引用启动时注入的密钥。需要新增密钥时，启动或分叉 Run 并通过 `--secret <alias>` 注入。轮换后的值用于新 Run，本地 `watch --reveal-secrets` 使用 Vault 中的当前值还原占位符。

注入记录保存在插件进程内。重载后，旧 Run 中带密钥占位符的 `steer` 会在严格模式下被拒绝。仍需继续引用密钥的 Run 可以在重载前先完成。
