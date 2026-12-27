# AgentTune 先验实验

对应[作者仓库](https://github.com/intlyy/AgentTune/tree/9b68872434665ef552b98999b05a785cb5d7aa4c)和[原文](https://renata.borovica-gajic.com/data/2026_sigmod.pdf)第 4–8 节。这里提供适配现有 Qtune 测试机的驱动。原仓库单独放在 sources/AgentTune，保留原始提交，不复制示例凭据或上游源码到 Qtune。

## 运行条件

使用隔离的 MySQL 8 实验实例以及 gptbench 已准备的环境。脚本会重启数据库并在专用 g38 数据库上回放快照，不能在生产库运行。先确认当前没有其他测试，state/gpt100/env 及 state/gpt38 数据集、同级 DTune 环境文件和 MySQL 基准配置已就绪。只在 Qtune 根目录运行一次。

```sh
mkdir -p state/agent50
nohup setsid bash agentbench/start.sh </dev/null >>state/agent50/queue.log 2>&1 &
python3 agentbench/progress.py
```

独占 state/online.lock。正常退出、异常退出或收到 TERM 后恢复调优前的配置文件。强制 kill 或宿主掉电后须先核对持有的配置文件与数据库状态。干净退出后再次启动，已完成负载不重跑，当前负载按持久化的已评测步骤和选出的同层候选继续。不要手工删除中间文件。单个负载异常时检查 failed.json 和 queue.log，队列不会把缺失记录补为成功。

## 复现口径

- Twitter、TPC-C、YCSB-B、SmallBank、TPC-H、JOB 顺序执行，沿用 gptbench.official 的数据、负载权重和 10 终端，预热 30 秒，计量 120 秒。每个候选重启并核验实际参数。独立默认配置为第 0 行，之后每次实测算一步，25 层共 50 步。按论文 step 预算不做 GPTuner 额外的刷新最佳后复测。前四者计 TPS，后两者为窗口内完成的查询数/秒，不能与事务速率直接合并。
- 写入型快照沿用上一次实验的模板，每负载开头仅还原一次。只复用数据及基准工具，选参和搜索不读取 GPTuner 历史。检查统计信息、默认点查索引和分析负载执行计划。JOB 的导入按缓存行数恢复，解析两个表中的字面反斜杠并复核列宽。
- 作者示例依赖 MySQL 5.7、离线工作负载文件、Flask/RDS 示例服务。此处从官方源读取三个阶段的任务提示、100 个候选的说明与详细范围，沿用按原文件位置匿名编号。实际使用 MySQL 8 可用、保持持久性和查询语义、符合测试机约束的候选。选择和剪枝使用源码温度 0，配置推荐使用温度 1、top-p 0.98。DeepSeek 关闭额外思考，请求结构化 JSON。对原示例中的字符串切片参数、ID 回映射及未初始化循环用本地驱动适配。
- 通过 MySQL 语句摘要出现次数和实际 schema 构造读写比例、谓词、聚合、排序及表列访问特征，分析负载用完整查询集。对外仅发送匿名汇总、硬件及数据库信息、旋钮与指标，SQL 文本留在本机。执行后读启用的 InnoDB 指标。与原始离线分析器不逐字等价。
- 每负载选择 20 个参数，并联合裁剪范围，校验枚举、原生步长和相关约束。每个父节点独立抽样 3 次，按官方 config_rank.sort_list 的逐参数质心距离排名之和选取 2 个配置实测。最多保留 5 个高吞吐量样本。范围校验失败只重采不落库，启动失败和回读不符单独记录，不记为有效评测。
- 缓存开销按实际返回的输入 token 加权。固定任务、输出格式、参数域和负载摘要前置，参数键排序，历史和父配置在后，兄弟节点连续请求。模型输出逐次生成，未缓存抽样结果。usage.jsonl 包含所有阶段的调用和命中/未命中统计，缺失数据单独处理。
- state/agent50/<负载>/rounds.csv 汇总实测，history.jsonl 记每步配置和指标，beams.jsonl 记候选、验证和排名结果，selection.json 和 ranges.json 记筛选与剪枝。wall_s 为该行所用时间，整层生成开销计入该层第一行，初始化导入不含在内。用 status.json 与 queue.log 跟踪进度。

离线测试使用 `PYTHONPATH=$PWD/agentbench:$PWD/gptbench:$PWD state/gpt100/env/bin/python agentbench/test_offline.py`。

## 候选去重与异常续跑

论文第 7.1 节明确先删除重复、不合法、不安全的候选。作者公开的 config_rank.py 本身未去重，本驱动在映射到 MySQL 的有效步长后、调用原排序函数前，按本层完整配置去重。独立样本不足两个不同的合法候选时才补采，至多补采五次。不同层可以再次测试相同配置。首次 Twitter 实验保留初始三个样本，按论文复核后两个不同候选均入选且得分相同。第 1 步已测者保留，第 2 步改测另一套，原始排序与复核结果均在该层记录可查。

额外的 fallback.py 是当前六负载实验的延迟恢复程序，与模型调用及桌面自动化独立。仅在确认工作进程消失、任务未完且五小时无人恢复后，检查独占锁、数据库配置是否已原样恢复、磁盘和服务。通过后才尝试续跑，总计最多两次。不会自动强杀进程、覆盖遗留配置或删除数据。要手工暂停，先在 state/agent50 中创建 PAUSE 标记并暂停桌面自检，再停止实验。恢复前核对状态并撤销标记。用 python3 agentbench/fallback.py --check 可进行只读检查。
