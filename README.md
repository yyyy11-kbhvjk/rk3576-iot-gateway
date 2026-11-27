# RK3576 Industrial IoT Gateway

基于 RK3576（ARM64）和嵌入式 Linux 开发的 C++ 工业物联网网关原型项目。

## 系统架构

Windows Python Modbus TCP Simulator
    ↓ Modbus TCP
Neuron 2.15.0（RK3576）
    ↓ MQTT
Mosquitto Broker
    ↓
C++ Gateway
    ├── MQTT 接收与 JSON 解析
    ├── 有界线程安全队列
    ├── SQLite 批量事务写入
    ├── 消息幂等与内容冲突检测
    ├── 温度告警状态管理
    └── Transactional Outbox
            ↓ MQTT QoS 1
       Upstream Receiver
            ↓
       应用层 ACK

## 技术栈

- C++17 / CMake
- Embedded Linux / ARM64
- MQTT / libmosquitto
- SQLite3
- nlohmann/json
- Modbus TCP / Neuron
- std::thread / mutex / condition_variable

## 核心功能

1. MQTT 遥测数据接收与解析。
2. 有界线程安全队列及独立数据库工作线程。
3. SQLite 批量事务写入与温度告警。
4. 显式 msg_id 和自动生成标识的消息幂等处理。
5. 重复消息识别及内容冲突检测。
6. UUID v4 Outbox 事件、重试和应用层 ACK。
7. 网关重启后的持久化消息去重。

## 构建

依赖：CMake、C++17 编译器、SQLite3、
libmosquitto、nlohmann/json。

```bash
cmake -S gateway -B gateway/build
cmake --build gateway/build -j2
```

## 运行

启动本机 Mosquitto 后：

```bash
RK3576_GATEWAY_DB=gateway/data/telemetry.db \
  ./gateway/build/gateway
```

MQTT 订阅主题：

`rk3576/modbus/group-1`

## 测试结果

- 模拟 Modbus 数据完整链路：9/9 条成功存储与 ACK。
- 上下游 Payload 一致性：9/9。
- 重复消息、内容冲突及跨重启幂等测试通过。
- SQLite 完整性检查通过。

详见 `docs/PROJECT_A_FINAL.md`。

## 项目范围

本项目使用 Python Modbus TCP 模拟数据源，
未接入真实工业传感器。

本项目是学习与验证用途的工业网关原型，
尚未完成生产环境部署和长期稳定性认证。
