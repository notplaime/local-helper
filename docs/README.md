# Local Helper 文档导航

| 想做什么 | 从哪里开始 |
|---|---|
| 了解个人档案的用途 | [项目简介](项目简介.md) |
| 安装和使用当前代码 | [中文上手指南](../README.zh-CN.md) · [English](../README.md) · [独立本地 MCP](../README.zh-CN.md#接入-mcp-客户端) |
| 查看 5.5 的交付范围 | [设计](5.5.md) · [职责决策](adr/0001-memory-boundary.md) · [验收方法](5.5-验收.md) |
| Check and confirm the 5.5 memory questions, or use private ones | [Guide](memory-evaluation.md) · [Files and fields](../evaluation/memory/README.md) |
| 追踪需求、阻塞和证据 | [版本里程碑](https://github.com/shabi640/local-helper/milestone/1) · [Issue 索引](待办.md) · [协作流程](../CONTRIBUTING.md) |
| 接入采集器 | [Collector contract](collector-contract.md) · [上传协议](protocol.md) · [Chronicle 基线与对照](chronicle-baseline.md) · [主力浏览器保真度](browser-fidelity.md) · [Apple Notes 保真度](notes-fidelity.md) · [Mac 配置](mac.md) · [屏幕记录](screen-capture.md) |
| 管理原件和派生资料 | [备份清单与恢复目标](backup-inventory.md) · [删除与预演](删除.md) · [本地向量](local-embedding.md) · [语音转写](语音转文字.md) |
| Decide what each source may be used for | [Authorization](authorization.md) |
| 使用默认秘书 | [客户端入口](秘书.md) · [App](秘书App.md) · [签名接口](秘书接口.md) · [后台](秘书后台.md) · [网关](秘书网关.md) · [模型接线](模型接口.md) |

## 如何判断当前状态

- **工程基线**以[第五阶段收尾](秘书五阶段收尾.md)和[固定验证清单](../evaluation/stage5-close.json)为准。纯工具服务、完整采集服务和签名会话有不同的启动条件。
- **计划**以对应 Issue 界定范围。5.5 的方案、初始指标和已采纳的架构决策不能用来证明某项功能已可用。
- **运行环境**以实际配置和独立部署记录为准。早期文档中的设备名称、日期、模型和实验数字仅适用于当时的样本。部署前应重新核实。
- **历史记录**包括[日志](日志.md)、[离线评测](../evaluation/README.md)和历次阶段报告。它们保留当时的代码与结果，不再分派任务。旧文档与当前入口有差异时，使用上表当前指南和对应版本的测试证据。

## 从一条需求追到代码

以[重复消息时间查询 #24](https://github.com/shabi640/local-helper/issues/24)为例。先从父项确认要解决的历史回查问题，再看前置基线、代码链接、复现条件和验收项。交付后沿 PR 和提交记录查看实现与独立审查。是否部署需要另一份环境证据。
