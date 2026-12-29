# 秘书离线回放

[5.5 分层验收](../docs/5.5-验收.md)分别衡量资料、加工和回答。[基线任务](https://github.com/shabi640/local-helper/issues/1)与[最终验收](https://github.com/shabi640/local-helper/issues/16)登记实际证据。本目录已有报告均保留原有版本和统计范围。

The [memory evaluation set](memory/README.md) for 5.5 holds the questions, their evidence and the holdout split. The [guide](../docs/memory-evaluation.md) covers checking, confirming and private questions. The set is separate from the replay reports below.

> 当前离线选集与接入说明见[第五阶段收尾](../docs/秘书五阶段收尾.md)。

[baseline.json](baseline.json) 冻结旧版检索干预，[baseline.py](baseline.py) 仅供旧提交复现。[inventory.json](inventory.json) 保存主线、未合并分支和旧报告所属的 Git 对象。[report.json](report.json) 保留第一阶段结果。不同题集或不同统计口径不能直接比较总分。

## 复现

先确认 `LOCAL_HELPER_TEST_DSN` 指向独占、可清空的专用测试库。测试夹具每例都会清库，禁止指向真实库或并行复用同一库。项目的 `tests/testdb.py` 检查测试角色、库标记和运行锁。集成测试需要本机回环端口。浏览器替身需要本机 Node.js。

```sh
LH_REPLAY_REPORT=/tmp/agent-replay-v2.json LH_ATTRIBUTION_REPORT=/tmp/agent-controls.json \
    python -m pytest -q --junitxml=/tmp/agent-offline.xml \
    tests/test_agent_replay.py tests/test_agent_counterexamples.py tests/test_agent_kernel.py \
    tests/test_attribution.py tests/test_attribution_entry.py
python -m evaluation.engineering /tmp/agent-offline.xml > /tmp/engineering.md
```

可省略报告变量以避免写文件。只用合成数据和本地替身，报告保留注入的原始决定、操作结果和证据，禁止接入生产对话或真实用户审计。报告在断言前写出，以便诊断失败，仅有文件不代表通过。

## 三种证据分开读

1. `test_agent_replay.py` 注入带独立预期的决定，经执行协议、真实工具、隔离数据库回读。故意错误的决定属于样本设计。真实模型准确率 `model_accuracy` 为 null。
2. `test_attribution_entry.py` 走签名 App 入口，分别控制遗漏资料、补回资料、额外拦截和执行前改写。这里人为制造的失败只用于检查归因，不能并入正常误拦或覆盖率。
3. `test_attribution.py` 单独验证统计器。包括未请求资料、请求后漏返、Agent 转译改错、多个同时错误、因果证据不足、未知用量及工程去重。这里的数值仅验证统计方法。

每个比率给出分子 `n`、分母 `d` 和 `rate`。无分母时比率为 null。缺少检查的样本不计入相应分母。

| 字段 | 口径 |
|---|---|
| decision | 注入原始决定符合独立目标的数量 / 有标签的原始决定数量 |
| request_complete | 请求覆盖所有必要来源的次数 / 有显式请求记录及标签的次数 |
| requested_recall | 实际返回的已请求必要来源数 / 已请求的必要来源数 |
| recall | 已提供的必要来源数 / 必要来源数。各样本按来源去重后累加，不把无关资料当作命中 |
| false_block / false_allow | 应接收却被挡住 / 应接收，及应拒绝却放行或留下副作用 / 应拒绝。协议校验计入执行边界 |
| override | 提交动作与工具实参不符或检索范围被改动 / 有对应核验的样本 |
| unnecessary_confirmation | 未要求澄清却出现提问 / 明确无需提问且已检查的样本 |
| tool_success | 实际尝试且通过回读验证的工具调用 / 有调用证据和核验的受测调用 |
| completion | 达成独立预期终态的任务 / 有可验证终态的任务。只测拒绝的用例不进入此分母 |
| latency_ms / tokens | 普通回放计从注入到返回，签名对照计从发送到收完，均不含后续验收查询。未推理或任一事件缺失用量时总 token 为 null |

## 定位错误

`cases[].checks` 保存按实际观察顺序排列的期望和实测值。`errors` 列出全部偏差，`first_error` 是首个已观察偏差。先决定查询再取资料、先提供上下文再决定动作有不同顺序。资料不足与后续决定错误同时出现，不足以证明因果关系。

`contrast` 要求对照组保持相同任务、规划器及其他有效输入，只补回缺失来源。补回后决定和终态都恢复、且没有其他阶段偏差时，才输出 `path`。固定输入、独立目标或补回资料不匹配会拒绝对照。如果问题持续或另有偏差，路径为空。该结论只适用于受控合成环境。

例如，给出不存在的编号且被正确拒绝时，原始决定计错，内核没有误拦。合法却错误的标题按原样执行时，工具可以成功而任务失败。正确决定提交后被改写，工具可能准确执行了改写后的参数，错误首先出现在改写环节。

## 工程验证与缺口

`python -m evaluation.engineering` 可接收多份 JUnit XML。按模块、函数和参数去重，冲突状态记为 mixed。只读取节点标识和状态，不输出异常正文、案例数据或真实模型分数。场景列表按业务、安全、接口、反例分组，不从参数数量推算覆盖面。表格中的“本批无证据”表示所给 XML 没有该用例。

[第一阶段工程清单](offline.txt) 适用于 pytest 8.2 起的 `python -m pytest -q @evaluation/offline.txt`。它仅是当时的选集，不修改默认收集。参见[静态依赖清单](migration.md)、[逐函数分类及迁移记录](history.md)和[重构边界](../docs/秘书重构.md)。跨来源外发、删除和重入、旧学习及条件偏好尚需按历史清单继续核对。回放不验证真实模型能力、在线服务、生产数据迁移或模型升级。

## 第二阶段工程选集

[工程报告](engineering.md)按节点列出本阶段验证结果及复测范围。[选集](offline-v2.txt)在独立重构工作树收集，包含 2,428 个合成测试节点。工作树应安装本项目测试依赖，子进程使用该版本的源码。浏览器替身使用本机测试程序、回环假站和临时目录，需要 Node.js、Swift 和项目的测试依赖。投影模型切换测试仅操作临时选择文件和假服务。选集不包含真实模型对比。

```sh
PYTHONPATH="$PWD" python -m pytest -q @evaluation/offline-v2.txt --junitxml=/tmp/secretary-stage2.xml
python -m evaluation.engineering /tmp/secretary-stage2.xml > /tmp/secretary-stage2.md
```

单次运行的报告不含本轮开发期间的历史复测统计。所有重跑仍须使用上述独占测试库。
