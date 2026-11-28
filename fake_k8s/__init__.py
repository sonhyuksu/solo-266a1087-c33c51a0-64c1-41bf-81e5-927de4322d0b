"""本地 Kubernetes API 替身（fake-k8s）。

复现要点
========
真实集群出现 ``PATCH 已生效但响应超时`` 时，服务端状态其实已经更新。
替身严格按这个顺序处理故障请求：

1. 先把 PATCH 合并进内存中的 CronJob 对象（状态已生效）；
2. 再按故障规则挂起连接（delay > 客户端超时）或直接断开，
   让客户端拿到超时/连接错误，但 ``GET`` 能看到新状态。

故障注入方式
============
- 管理接口 ``POST /__admin__/faults`` 配置规则（支持 method/路径/namespace/name
  匹配，动作 delay/drop/error，支持 times 次数限制）；
- 单次请求也可用请求头 ``X-Fake-K8s-Fault: {"action":"delay",...}`` 触发；
- 所有“已生效但超时”的请求都会出现在 ``/__admin__/requests`` 审计日志里。
"""
