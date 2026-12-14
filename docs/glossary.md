# 术语表

| 术语 | English | 定义 |
|---|---|---|
| 项目 | project | 一个 git 仓库及项目根下的 `.merge-train/` 状态目录；每个项目运行一个 merge-train 服务实例。 |
| target 分支 | target | 接收落地提交的分支；通常长期存在，匹配 `allowed_targets` 的临时集成分支可注册、用完即删，`targets` 记录保留。 |
| 合并火车 | train | 为某个 target 分支按接收顺序排列、检查和落地的合并段序列。 |
| 合并段 | segment | 会话基于下一基点（普通提交）或有效插入点（urgent 提交）构建并提交的线性分支，包含一个或多个工作分支的提交；合并火车接收、检查和落地的单位。 |
| 下一基点 | next_base | 下一个合并段应基于的提交；已接收未落地部分的末端，队列空时等于 target head。文档中的“落点”与它同义，不指 target 末端。 |
| 作废 | void | 放弃一个合并段；后续合并段一并作废。下一基点按原因回退到前一个未落地段 head 或 target head，urgent 插入设为 urgent 段 head，外部改动设为新 target head。 |
| 失败动作 | failure action | 调用方对一次失败检查选择 retry、accept 或 cancel，服务只执行动作，不判断原因。 |
| 断枝 | breakage | target 分支自身的检查失败、普通提交与普通检查暂不接收的状况；urgent 合并段不受此限。 |
