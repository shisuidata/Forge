---
title: 接入你的 Agent（MCP）
description: 用 forge mcp 让 Claude Code 等 MCP 客户端在 Forge 授权内查询，范围外由人审核；用 forge connect 接上你自己的只读数据库
---

## 它做什么

`forge mcp` 让 Claude Code、Cursor 等 MCP 客户端，以 Agent 自己的身份使用 Forge。它在你的电脑上以 stdio 运行，只调用 Forge 的受治理 v2 API：

- Agent 可以查看自己的授权范围、提交 SQL、执行 Forge 判定为 `ready` 的查询、读取结果与证据、取消尚未执行的查询。
- **没有审批工具。** 超出自主范围的查询会停在 `review_required`，只能由指定的真人在 Agent 会话之外批准。
- 被拒的查询会说明哪一道检查没有通过，模型可以据此修改 SQL 再提交。

MCP Server 由你自己部署和运行。本项目不托管任何服务，数据不会离开你的环境。

## 1. 安装

先按[五分钟上手](/guides/quickstart/)安装公开源码，然后在同一个虚拟环境里安装可选的 MCP 依赖：

```bash
cd Forge
source .venv/bin/activate
pip install -e ".[mcp]"
```

Forge 的发行包名是 `forge-gate`（命令和 import 仍是 `forge`），目前还没有发布到 PyPI，请从源码目录安装。PyPI 上的 `forge` 是另一个无关项目，不要 `pip install forge`。

## 2. 用合成数据体验

```bash
claude mcp add forge-demo -- forge mcp --demo
```

`--demo` 会为每次会话新建一个只含合成数据的本地 Forge 服务（目录 `~/.forge/mcp-demo`，每次启动重建），并给 Agent 签发一份 12 小时的授权：

| 表 | Agent 能做什么 |
|---|---|
| `numbers` | 授权内自主执行 |
| `secrets` | 可以提交，但必须等人批准 |

在 Claude Code 里让 Agent “列出 numbers 表的数字，再统计 secrets 表的行数”。第一条会直接返回结果；第二条会停下来，并请你在**自己的终端**运行：

```bash
forge review --demo qr_<query-run-id>
```

`forge review` 会显示实际 SQL、请求者、目的和范围，输入 `y` 后只批准这一次。批准后让 Agent 再读取一次结果即可。关闭客户端时，演示服务随之停止。

`forge review` 没有交互式终端时拒绝运行，因此 Agent 的非交互 shell 不能替你批准。演示模式下合成审核人密钥与 Agent 在同一台机器上，有文件访问能力的 Agent 理论上仍能读到它；因为数据是合成的才可以接受。正式部署时，审核人凭证不要放在 Agent 所在的机器上。

## 3. 接上你自己的数据库

`forge connect` 把同一套关口放到你已有的数据库前面，让 Agent 的第一条受控查询跑在你自己的表结构上。准备一个**只能读**的数据库角色，然后：

```bash
export FORGE_DATABASE_URL='postgresql://forge_reader:…@db.internal:5432/shop'
forge connect --autonomous paid_orders
```

这条命令会一直运行，依次做三件事：

1. **检查这个角色不能写。** PostgreSQL 上实际检查角色权限：超级用户、写入类预置角色、`CREATE`、表和列的写权限。发现任何一项就拒绝启动，并列出发现的权限和创建只读角色的示例。SQLite 文件以只读方式打开。其他数据库目前无法检查权限，必须显式加 `--assume-readonly` 才继续，并标为“未验证”。
2. **从库结构生成 Registry 草稿。** 只收这个角色可以 `SELECT` 的表和视图，只含结构：字段、类型、主键和已声明的外键。不读取任何数据行。之后你在 `registry.json` 里补的说明，下次运行会保留。
3. **启动只监听本机的 Forge 服务，并给本地 Agent 签发授权。** 默认所有表都要等你审核；只有用 `--autonomous` 点名的表可以自主执行。`--tables` 可以进一步收窄 Agent 能查询的范围。

另开一个终端，把它接到 MCP 客户端。客户端配置里不保存任何凭证：

```bash
claude mcp add forge -- forge mcp --connect
```

Agent 的查询停在 `review_required` 时，在你自己的终端读过实际 SQL 再批准：

```bash
forge review --connect qr_<query-run-id>
```

想知道这段时间发生了什么，不用逐条翻记录，要一份摘要：

```bash
forge audit --connect --days 7
```

它输出一份 Markdown：Agent 请求了多少查询，多少条自主执行，多少条经人批准后执行，多少条被拒以及原因，谁批准的，读了哪些表。摘要不含 SQL 文本、问题和结果数据，只有管理员能读；加 `--out audit.md` 可以存成文件转交给不在场的人。

几个常用选项：

| 选项 | 作用 |
|---|---|
| `--tables a,b` | 只允许 Agent 查询这些表或视图（默认：该角色默认 schema 中全部可读对象，最多 127 个） |
| `--autonomous a,b` | 这些表免审核（默认：没有） |
| `--hours 12` | 授权有效期，最长 24 小时；到期后重新运行 `forge connect` 续期 |
| `--workdir 目录` | 状态与审计记录的位置（默认 `~/.forge/connect`），一个目录只对应一个数据库 |
| `--db-env 变量名` | 从哪个环境变量读取数据库 URL（默认 `FORGE_DATABASE_URL`） |

审计记录在重启后保留，可以在命令输出给出的本机 Dashboard 地址查看。数据库 URL 只传给服务进程，不写入磁盘。范围不变时重启会沿用同一份授权和端口，MCP 客户端不用改配置。

:::caution[单机形态的边界]
管理员和审核人的密钥，与 Agent 的密钥是同一台机器上的文件。能读你文件的 Agent 也能读到它们。所以在这种形态下，`forge review` 防的是误操作，不是有意越权的 Agent。审批必须由人掌握时，请把 `forge connect` 放到另一个系统用户或另一台主机上运行，或按下一节正式部署。
:::

## 4. 接入你自己的 Forge 服务

管理员先为 Agent 签发凭证和授权（Mandate），步骤见 GitHub 上的 [README：Connect your own agent](https://github.com/shisuidata/Forge#connect-your-own-agent-governed-api-v2)。然后把 Agent 凭证和授权交给 MCP 进程：

```bash
claude mcp add forge \
  -e FORGE_BASE_URL=https://forge.internal \
  -e FORGE_API_KEY=<Agent 凭证> \
  -e FORGE_MANDATE_ID=md_<授权> \
  -- forge mcp
```

客户端会把这些值保存在自己的配置文件里，请按密钥管理。审核人用自己的凭证批准：

```bash
FORGE_BASE_URL=https://forge.internal FORGE_API_KEY=<审核人凭证> forge review qr_<id>
```

## 边界

- 查询结果会返回给 Agent，进入模型上下文。敏感表不要放进自主范围，或不要放进授权；优先暴露去掉敏感字段的视图。
- Forge 的只读检查不能替代数据库权限；数据源必须使用只读账号。数据库角色始终是最后一道边界。
- 每条查询都在只读的数据库会话里执行。即使 Forge 的 SQL 检查漏掉了写语句，数据库也会拒绝。已在 SQLite 和 PostgreSQL 上验证；MySQL 的对应语句没有在真实服务上跑过；BigQuery 和 Snowflake 没有这种开关。
- 审计摘要只统计到达 Forge 的请求，看不到绕过 Forge 的访问。一条查询通过，说明它被授权且只读，不说明口径一定正确。
- `forge connect` 的只读检查只说明没有发现写权限，不能排除以该角色身份写入的 `SECURITY DEFINER` 函数；只读取该角色的默认 schema（要暴露其他 schema，请设置角色的 `search_path`）。
- 自动生成的 Registry 草稿没有业务口径。查询能跑通不等于口径正确。
- 已实测：Claude Code 2.1.312 + MCP Python SDK 2.3.0（2026-10-28，合成演示）。Cursor 等其他客户端尚未实测。
- `forge connect` 已实测：SQLite 文件与本机 PostgreSQL 17 上的测试数据（2026-12-11，经 MCP 官方客户端）。MySQL 等其他数据库、真实业务数据和真实 Agent 客户端尚未实测。
- 这是维护者自己的验证，不是外部采用证据。如果你独立试过，欢迎通过 [Quickstart 回执表单](https://github.com/shisuidata/Forge/issues/new?template=quickstart-adoption.yml)告诉我们卡在哪里。
