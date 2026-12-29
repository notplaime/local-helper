# 浏览记录采集器（Chromium History）

[采集契约](collector-contract.md) · [保真度证据](browser-fidelity.md) · [授权](authorization.md) · [Story #49](https://github.com/shabi640/local-helper/issues/49)

[`collectors/browser_history.py`](../collectors/browser_history.py) 读一份指定的 `History`，每次访问送一条 `browser.visit`。读什么、身份、时间、删除的含义写在文件开头的声明里。只在合成库上验证过，没有读过真实数据。合入不等于准许采集。

## 运行

```bash
BROWSER_SOURCE=mac:chrome:default BROWSER_HISTORY='<配置文件夹>/History' BROWSER_GENERATION=1 python -m collectors.browser_history
```

三样都要本人写明，没有默认值，也不会去找别的配置。照写的用：文件名前后的空白也是名字的一部分，`History` 和 `History ` 是两个文件。`BROWSER_SOURCE`、`BROWSER_GENERATION` 前后有空白，或者哪一样空着，不读就结束。`LOCAL_HELPER_URL`、`LOCAL_HELPER_TOKEN` 和别的采集器一样。跑一遍就结束，搬不完的返回 1。一份配置用一个 `BROWSER_SOURCE`，定下来就不改。第一次会停下来，给出一行 `local-helper confirm …`，由本人确认这是新来源。

`BROWSER_HISTORY` 写库文件本身：一个普通文件，只有这一个名字，`-wal`、`-journal` 在它旁边。文件叫什么都行。上层文件夹可以是链接，`profile_id` 取真正的文件夹名。文件的别名（符号链接、硬链接）不支持：`-wal`、`-journal` 跟着库文件的名字走，从别名找不到，会少读。哪种文件能读只由 [`sqlite_snapshot.py`](../collectors/sqlite_snapshot.py) 判断。

这个来源没被允许采集、保留，或者对这台设备关着时（[授权](authorization.md)），在碰 `History` 以前就以 403 结束，书签不动。允许以后从原处接着。

## 一条记录

`t_event_ms`、`t_captured_ms` 都是访问时间（UTC，向下取到毫秒），所以重读不会多出版本。`payload`：

| 字段 | 含义 |
|---|---|
| `profile_id`、`db_generation`、`visit_id`、`url_id` | 配置的文件夹名、`BROWSER_GENERATION`、原库的两个编号 |
| `visit_time_chrome_us`、`sub_ms_us` | 原值（1601 年起的微秒）和毫秒以下的微秒数 |
| `url`、`title`、`title_scope` | `url` 为空：`urls` 里那一行没有了。`title` 是读取时这个网址的标题，不是访问当时的 |
| `from_visit`、`opener_visit`、`transition` | 原值。重定向的每一跳各是一条，用 `from_visit` 对上同一个 `db_generation` 里的 `visit_id`。0 是没有 |
| `visit_duration_us` | 读取时的值，以后写进去的看不到 |
| `visit_source`、`visit_source_label` | 原值，和 `local`、`synced`、`extension`、`imported`、`unknown`。`synced` 只说明来自同步 |
| `device`、`account` | 一直是 `null`：库里没有证据，不拿现在登录的账号补 |
| `schema_gaps` | 这个库缺的列或表。对应的字段是空的，意思是不知道 |

`visit_source` 表在、没有这一行，才是 `local`。表或列缺了、它的 `id` 不是单独的 `INTEGER PRIMARY KEY`、值是空的或不认识，都是 `unknown`。

## 读不准的

读不准的一行只有它自己进 `stuck`，其余照常，每次运行再试，修好就补上：

- `url`、`title` 里有 NUL 或不是 UTF-8。总账原样存不下，不清理后再发：清理完，两个不同的地址可能变成同一个。空的标题是正常内容，和没有标题（`null`）分得开。
- 类型不对，`urls` 里有这一行而 `url` 是空的，没有写时间，或者总账不收（时间超出范围、超过 512 KB）。

书签用收下了的最后 100 行的时间认库，还有一行对得上就接着走。没收下的行不作数，所以改好它的时间不算换库。收下的行时间变了，仍然停住。

`lost.unproven` 是 `n` 里证明不了丢过的个数，也就是空着的编号：可能没读到就删了，也可能从没用过。读到过、没收下、后来被清掉的只加进 `n`。没有 `unproven` 的是以前的记录没有说，不是 0。

`lost` 里有 `unknown: true` 时，`n` 不是确数：空着的编号证明不了丢过东西，换库以后也数不出旧库最后还有几条。这两样以后一直留着，换了库也带过去。有 `unknown` 的，`why` 里也写明，因为 `local-helper status` 现在只显示 `why`（[#30](https://github.com/shabi640/local-helper/issues/30)）。没有 `unknown`、`unproven` 是 0 的，每一个都是读到过、没收下、后来被清掉的。

## 停住了怎么办

停住时什么都不送，位置不动，`local-helper status` 看得见，别的来源、别的流照常。

| 原因 | 处理 |
|---|---|
| 读不了 `History`（没有文件、是文件夹或别名、没有权限、残缺、缺必需的列、有小于 1 的编号、一直在变） | 修好后下一次自己接上。书签里写着读不了和出错的类型，具体原因在这一次的日志里。写的路径在别的文件夹里、又读不了的，说明不了是这一份配置：只有日志，返回 1，书签不动。刚换了 `BROWSER_GENERATION`、以前的库刚回来也一样：读成了、存下一批才算换（[契约第 3 节](collector-contract.md#when-the-identity-is-not-certain)），打得开、第一页却读不了的不算。在那以前位置、没搬成的、本人的确认都留在原来那一代，改回原来的名字就接着走。存过一批以后才读不了的，已经收下的作数，停在那一页前面 |
| 读不了 `History`，日志里说没有 `visits.id` 或 `urls.id`，表里却有这一列 | 它不是单独的 `INTEGER PRIMARY KEY`（例如和别的列合成主键）：一个编号可能是几行，按编号读会丢掉访问或者配错网址，所以整份不读。多半是 Chromium 换了表结构，要先改采集器，不要改库 |
| 读过书签以后，有别的进程改了它 | 同一条流有两轮同时在跑，这一轮抄到的可能比书签旧。这一样不写进书签，`status` 里没有：另一轮写下的原样留着，不会把它看到、这一份里没有的当成丢了。下一次运行重新抄，不用处理。总是这样，就是有两个定时任务在用同一个来源，停掉一个 |
| 编号重新用过 | 库重建过，或者从旧备份恢复过。确认以后把 `BROWSER_GENERATION` 换成没用过的名字，从头收成新的条目，旧的不动 |
| 看不出编号还是不是原来那几行 | 书签记着的那 100 行都不在了，例如清空了全部记录，或者很久没用。处理同上。旧库里还有的访问会再收一遍，成为另一代的条目。以前的库回来过的，见下面的限制 |
| 要确认设备、账户、库 | 照给出的那一行办（[契约第 3 节](collector-contract.md#when-the-identity-is-not-certain)）。换了配置文件夹也会问，另一份配置应该用自己的 `BROWSER_SOURCE` |

## 限制

- 库的代次由本人命名：核对过的表结构里没有建库时间或 UUID。
- 收下的行不再读，后来改动的时长、来源、标题都看不到。
- 以前的库回来以后从头再收，越过离开时的位置接着走，那以前空着的编号不再计入 `lost`。离开以后又删过那最后 100 行里的哪一行，旧的位置就回不到原样，以后每次运行照旧核对它。等那 100 行在库里都没有了（例如到期清理），就按“看不出”停住，不会悄悄接着走。
- 浏览器里的删除和到期清理都不送删除（[#50](https://github.com/shabi640/local-helper/issues/50)）。书签走过的空编号计入 `lost`，也计入 `lost.unproven`，带 `unknown`。两次运行之间新增又删掉的末尾几行，要等后面有新访问才数得到。第一次运行中断过的，剩下那一段原有的空号也会算进去。
- 只认 #38、#39 核对过的列。新版 Chromium 多出来的列不读，也没有核对。
- 每次运行在临时目录抄一份库（[`sqlite_snapshot.py`](../collectors/sqlite_snapshot.py)），正常结束或出错都会删掉。进程被强行杀掉时会留在那里。
- [`evaluation/chronicle/adapter.py`](../evaluation/chronicle/adapter.py) 里读 Chrome 的那一半是 #41 的演示。这里验收以后它就可以去掉，不要两份都维护。抄库的办法已经只有一份，两边都用 `sqlite_snapshot.py`。
