# atelier-scheduler

**Atelier 域:scheduler** —— 任务生命周期状态机(queued→running→succeeded/failed/cancelled)+ 发布出闸。

作 git 子模块挂进变体域根:`src/scheduler`,atelier-core 按"目录即路由"发现。

## 导入约定
- 内核:绝对 `from atelier_core.core import …`
- 自身:相对 `from ..header import …` / `from ..schema import …`

## 必带伙伴(共存组件)
- **engines**(`from ..engines import …`)——须与 engines 一起存在
